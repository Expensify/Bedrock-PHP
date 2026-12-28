<?php

declare(strict_types=1);

use Expensify\Bedrock\Client;
use Expensify\Bedrock\Exceptions\BedrockError;
use Expensify\Bedrock\Exceptions\ConnectionFailure;
use Expensify\Bedrock\Exceptions\Jobs\DoesNotExist;
use Expensify\Bedrock\Exceptions\Jobs\IllegalAction;
use Expensify\Bedrock\Exceptions\Jobs\RetryableException;
use Expensify\Bedrock\Exceptions\TimeoutError;
use Expensify\Bedrock\Jobs;
use Expensify\Bedrock\LocalDB;
use Psr\Log\LoggerInterface;

/*
 * BedrockWorkerManager
 * ====================
 * This script runs from the command line and performs the following basic logic:
 *
 * 1. Wait for resources to free up
 * 2. Wait for a job
 * 3. Spawn a worker for that job
 * 4. Goto 1
 * After N cycle in the loop, we exit
 * If the versionWatchFile modified time changes, we stop processing new jobs and exit after finishing all running jobs.
 *
 * Usage: `Usage: sudo -u user php ./bin/BedrockWorkerManager.php --jobName=<jobName> --workerPath=<workerPath> --maxLoad=<maxLoad> [--maxIterations=<iteration> --versionWatchFile=<file> --writeConsistency=<consistency>  --enableLoadHandler --minSafeJobs=<minSafeJobs> --maxSafeTime=<maxSafeTime> --localJobsDBPath=<localJobsDBPath> --debugThrottle]`
 *
 * If BWM receives SIGTERM, it stops processing new jobs and exits without waiting for its workers.
 *
 * With --gracefulStop, this script instead stops a running BWM and waits for its workers, for use as the service's
 * ExecStop: `php ./bin/BedrockWorkerManager.php --gracefulStop --mainPID=<pid> [--killAfterSeconds=<seconds> --killGraceSeconds=<seconds> --localJobsDBPath=<localJobsDBPath>]`
 *   --mainPID           The PID of the BWM to stop. The service passes systemd's $MAINPID, which is empty when BWM
 *                       already exited on its own.
 *   --killAfterSeconds  How long to wait before sending SIGTERM to the workers of jobs that Bedrock can run again.
 *                       Default 300.
 *   --killGraceSeconds  How long to wait after that SIGTERM before sending SIGKILL. Default 30.
 * See gracefulStop().
 */

// Verify it's being started correctly
if (php_sapi_name() !== 'cli') {
    // Throw an exception rather than just output because we assume this is
    // being executed on a webserver, so no STDOUT.  Hopefully they've
    // configured a general uncaught exception handler, and this will trigger
    // that.
    throw new Exception('This script is cli only');
}

// Parse the command line and verify the required settings are provided
$options = getopt('', ['maxLoad::', 'maxIterations::', 'jobName::', 'logger::', 'stats::', 'workerPath::',
    'versionWatchFile::', 'writeConsistency::', 'enableLoadHandler', 'minSafeJobs::', 'maxJobsInSingleRun::',
    'maxSafeTime::', 'localJobsDBPath::', 'debugThrottle', 'backoffThreshold::',
    'intervalDurationSeconds::', 'doubleBackoffPreventionIntervalFraction::', 'multiplicativeDecreaseFraction::',
    'jobsToAddPerSecond::', 'profileChangeThreshold::', 'gracefulStop', 'mainPID::', 'killAfterSeconds::',
    'killGraceSeconds::', ]);

$isGracefulStop = isset($options['gracefulStop']);
$workerPath = $options['workerPath'] ?? '';
if (!$workerPath && !$isGracefulStop) {
    echo "Usage: sudo -u user php ./bin/BedrockWorkerManager.php --workerPath=<workerPath> [--jobName=<jobName> --maxLoad=<maxLoad> --maxIterations=<iteration> --writeConsistency=<consistency>  --enableLoadHandler --minSafeJobs=<minSafeJobs> --maxJobsInSingleRun=<maxJobsInSingleRun> --maxSafeTime=<maxSafeTime> --localJobsDBPath=<localJobsDBPath> --debugThrottle]\r\n";
    echo "   or: php ./bin/BedrockWorkerManager.php --gracefulStop --mainPID=<pid> [--killAfterSeconds=<seconds> --killGraceSeconds=<seconds> --localJobsDBPath=<localJobsDBPath>]\r\n";
    exit(1);
}

// Add defaults
$jobName = $options['jobName'] ?? '*'; // Process all jobs by default
$maxLoad = floatval($options['maxLoad'] ?? 1.0); // Max load of 1.0 by default
$maxIterations = intval($options['maxIterations'] ?? -1); // Unlimited iterations by default
$pathToDB = $options['localJobsDBPath'] ?? '/tmp/localJobsDB.sql';
$minSafeJobs = intval($options['minSafeJobs'] ?? 10); // The floor of the number of jobs we'll target running simultaneously.
$maxJobsForSingleRun = intval($options['maxJobsInSingleRun'] ?? 10);
$maxSafeTime = intval($options['maxSafeTime'] ?? 0); // The maximum job time before we start paying attention
$debugThrottle = isset($options['debugThrottle']); // Set to true to maintain a debug history
$enableLoadHandler = isset($options['enableLoadHandler']); // Enables the AIMD load handler

// The load handler counts only open jobs younger than this. An older open job keeps its row until it ends, so the job DB
// still records which job each worker runs.
const ACTIVE_JOB_MAX_AGE_SECONDS = 60 * 60;

// The fraction of run time the current batch of jobs needs to be in relation to the previous batch to cause us to
// back off our target number of jobs.
$backoffThreshold = floatval($options['backoffThreshold'] ?? 1.1);

// The length of time in seconds that we use to determine the average speed of jobs currently running.
$intervalDurationSeconds = floatval($options['intervalDurationSeconds'] ?? 10.0);

// The fraction of $intervalDurationSeconds that we block a double backoff from happening in. This keeps us from
// backing off to the base value on each successive run when we really only want to backoff by one step.
$doubleBackoffPreventionIntervalFraction = floatval($options['doubleBackoffPreventionIntervalFraction'] ?? 1.0);

// When we back off, we'll multiply the target by this value. Should be between 0 and 1.
$multiplicativeDecreaseFraction = floatval($options['multiplicativeDecreaseFraction'] ?? 0.8);

// Try to increase the target by this many jobs every second.
$jobsToAddPerSecond = floatval($options['jobsToAddPerSecond'] ?? 1.0);

$profileChangeThreshold = floatval($options['profileChangeThreshold'] ?? 0.25);

// Internal state variables for determining the number of jobs to run at one time.
// $target is the number of jobs that we think we can safely run at one time. It defaults to the number of jobs we've
// decided is always safe, and is continually adjusted by `getNumberOfJobsToQueue`.
$target = $minSafeJobs;
$lastRun = microtime(true);
$lastBackoff = 0;

// This is the name of a particular job if it made up over 50% of the jobs previously returned. Its purpose is to
// detect when we switch job types so that we can react appropriately.
$lastJobProfile = 'none';

$bedrock = Client::getInstance();

// Prepare to use the host logger and stats client, if configured
$logger = $bedrock->getLogger();
$logger->info('Starting BedrockWorkerManager', ['maxIterations' => $maxIterations]);
$stats = $bedrock->getStats();

if ($isGracefulStop) {
    gracefulStop(
        intval($options['mainPID'] ?? 0),
        $pathToDB,
        $logger,
        $stats,
        new Jobs($bedrock),
        intval($options['killAfterSeconds'] ?? 300),
        intval($options['killGraceSeconds'] ?? 30)
    );
    exit(0);
}

// Set up the database for the AIMD load handler.
$localDB = new LocalDB($pathToDB, $logger, $stats);
if ($enableLoadHandler) {
    $localDB->open();
    $query = 'CREATE TABLE IF NOT EXISTS localJobs (
        localJobID integer PRIMARY KEY AUTOINCREMENT NOT NULL,
        jobID integer NOT NULL,
        jobName text NOT NULL,
        started text NOT NULL,
        ended text,
        workerPID integer NOT NULL,
        retryAfter text,
        idempotent integer NOT NULL DEFAULT 0 CHECK (idempotent IN (0, 1))
    );
    CREATE INDEX IF NOT EXISTS localJobsLocalJobID ON localJobs (localJobID);
    PRAGMA journal_mode = WAL;';
    $localDB->write($query);
    addMissingLocalJobsColumns($localDB);
}

// If --versionWatch is enabled, begin watching a version file for changes. If the file doesn't exist, create it.
$versionWatchFile = @$options['versionWatchFile'];
if ($versionWatchFile && !file_exists($versionWatchFile)) {
    touch($versionWatchFile);
}
$versionWatchFileTimestamp = $versionWatchFile && file_exists($versionWatchFile) ? filemtime($versionWatchFile) : false;

// On SIGTERM, stop processing new jobs at the next check of the version watch file. Without a handler, SIGTERM kills
// BWM at once, which can leave jobs that GetJobs returned RUNNING with no worker.
$isStopRequested = false;
pcntl_async_signals(true);
pcntl_signal(SIGTERM, function () use (&$isStopRequested) {
    $isStopRequested = true;
});

// Wrap everything in a general exception handler so we can handle error
// conditions as gracefully as possible.
try {
    // Validate details now that we have exception handling
    if (!is_dir($workerPath)) {
        throw new Exception("Invalid --workerPath path '$workerPath'");
    }
    if ($maxLoad <= 0) {
        throw new Exception('--maxLoad must be greater than zero');
    }
    $jobs = new Jobs($bedrock);

    // If --maxIterations is set, loop a finite number of times and then self
    // destruct.  This is to guard against memory leaks, as we assume there is
    // some other script that will restart this when it dies.
    $iteration = 0;
    $loopStartTime = 0;
    while (true) {
        // Is it time to self destruct?
        if ($maxIterations > 0 && $iteration >= $maxIterations) {
            $logger->info('We did all our loops iteration, shutting down');
            break;
        }
        $iteration++;
        $logger->info('Loop iteration', ['iteration' => $iteration]);

        // Step One wait for resources to free up
        $isFirstTry = true;
        $jobsToQueue = 0;
        while (true) {
            $childProcesses = [];
            // Get the latest load
            if (!file_exists('/proc/loadavg')) {
                throw new Exception('are you in a chroot?  If so, please make sure /proc is mounted correctly');
            }

            if ($isStopRequested) {
                $logger->info('Received SIGTERM, stop processing new jobs');
                break 2;
            }
            if ($versionWatchFile && checkVersionFile($versionWatchFile, $versionWatchFileTimestamp, $stats)) {
                $logger->info('Version watch file changed, stop processing new jobs');

                // We break out of this loop and the outer one too. We don't want to process anything more,
                // just wait for child processes to finish.
                break 2;
            }

            // Check if we can fork based on the load of our webservers
            $load = sys_getloadavg()[0];
            $jobsToQueue = getNumberOfJobsToQueue();
            if ($load > $maxLoad) {
                $logger->info('[AIMD] Not safe to start a new job, load is too high, waiting 1s and trying again.', ['load' => $load, 'MAX_LOAD' => $maxLoad]);
                sleep(1);
            } elseif ($jobsToQueue >= 3) {
                // We ensure we ask minimum 3 jobs per GetJobs call, to avoid running tons of GetJobs calls back to back
                // to return just 1 job
                $logger->info('[AIMD] Safe to start a new job, checking for more work', ['jobsToQueue' => $jobsToQueue, 'target' => $target, 'load' => $load, 'MAX_LOAD' => $maxLoad]);
                $stats->counter('bedrockWorkerManager.currentJobsToQueue', $jobsToQueue);
                $stats->counter('bedrockWorkerManager.targetJobsToQueue', (int) $target);
                break;
            } else {
                $logger->info('[AIMD] Not enough jobs to queue, waiting 0.5s and trying again.', ['jobsToQueue' => $jobsToQueue, 'target' => $target, 'load' => $load, 'MAX_LOAD' => $maxLoad]);
                deleteJobsOfDeadWorkers($localDB, $logger);
                $isFirstTry = false;
                usleep(500000);
            }
        }

        // Check to see if BWM was able to get jobs on the first attempt. If not, it would add a full second each time it failed, skewing the timer numbers.
        if ($isFirstTry) {
            $stats->timer('bedrockWorkerManager.fullLoop', microtime(true) - $loopStartTime);
        }

        // Poll the server until we successfully get a job
        $response = null;
        while (!$response) {
            if ($isStopRequested) {
                $logger->info('Received SIGTERM, stop processing new jobs');
                break 2;
            }
            if ($versionWatchFile && checkVersionFile($versionWatchFile, $versionWatchFileTimestamp, $stats)) {
                $logger->info('Version watch file changed, stop processing new jobs');

                // We break out of this loop and the outer one too. We don't want to process anything more,
                // just wait for child processes to finish.
                break 2;
            }

            if (adminDownStatusEnabled($stats)) {
                $logger->info('ADMIN_DOWN status detected. Not spawning more child processes. Trying again after 1s.');
                sleep(1);

                // Don't query for new jobs until the status has been lifted
                continue;
            }

            // Ready to get a new job
            try {
                // Query the server for a job
                $response = $jobs->getJobs($jobName, $jobsToQueue, ['getMockedJobs' => true]);
            } catch (Exception $e) {
                // Try again in a random amount of time between 1 and 10 seconds
                $wait = rand(1, 10);
                $logger->info('Problem getting job, retrying in a few seconds', ['message' => $e->getMessage(), 'wait' => $wait]);
                sleep($wait);
            }
        }

        // Found a job
        $loopStartTime = microtime(true);
        $response = $response ?? [];
        if ($response['code'] == 200) {
            // BWM jobs are '/' separated names, the last component of which
            // indicates the name of the worker to instantiate to execute this
            // job:
            //
            //     arbitrary/optional/path/to/workerName
            //
            // We look for a file:
            //
            //     <workerPath>/<workerName>.php
            //
            // If it's there, we include it, and then create an object and run
            // it like:
            //
            //     $worker = new $workerName( $job );
            //     $worker->run( );
            //
            // The optional path info allows for jobs to be scheduled
            // selectively.  For example, you may have separate jobs scheduled
            // as production/jobName and staging/jobName, with a WorkerManager
            // in each environment looking for each path.
            $jobsToRun = $response['body']['jobs'];

            // Check what's running now.
            $runningCounts = [];
            $runningTotal = 0;
            $running = $localDB->readAll('SELECT jobName FROM localJobs WHERE ended IS NULL AND started >= '.(microtime(true) - ACTIVE_JOB_MAX_AGE_SECONDS).';');
            if ($running) {
                foreach ($running as [$runningJobName]) {
                    $jobParts = explode('?', $runningJobName ?? '');
                    $runningName = explode('/', $jobParts[0])[1];
                    if (isset($runningCounts[$runningName])) {
                        $runningCounts[$runningName]++;
                    } else {
                        $runningCounts[$runningName] = 1;
                    }
                    $runningTotal++;
                }
                $logger->info('[AIMD] current jobs (running):', $runningCounts);
            }

            // Now make a modified version of what's running that includes the jobs we just selected.
            $targetCounts = $runningCounts;
            $targetTotal = $runningTotal;
            foreach ($jobsToRun as $job) {
                $jobParts = explode('?', $job['name'] ?? '');
                $job['name'] = $jobParts[0];
                $workerName = explode('/', $job['name'])[1];
                if (isset($targetCounts[$workerName])) {
                    $targetCounts[$workerName]++;
                } else {
                    $targetCounts[$workerName] = 1;
                }
                $targetTotal++;
            }
            $logger->info('[AIMD] current jobs (target):', $targetCounts);

            // Now we want to detect if the new target profile is "significantly different" to the existing profile.
            // How?
            // What if we compute the percentages of the total for each job. This results in a sort of "stacked line
            // graph" model that totals to 100%, with each job type being some fraction of this total.
            // We can compute this for each currently running job, and then again for each target job, and we can
            // detect if any job's percentage has changed drastically between the two.
            // For example, imagine jobs A, B, C and D, each with 25% of the currently running set of jobs.
            // When we re-compute the averages for the new targets, suppose that we end up with:
            // Job A: 10%
            // Job B: 10%
            // Job C: 25%
            // Job D: 55%
            // This shows an increase in D of 30%, which may go over some threshold (it's unclear what to set this
            // threshold at) and indicate a "change of job profile".
            // Note that the change is detected not in the number of any particular jobs, but in the percentage of jobs
            // as a whole. This prevents a single job type going from 1% to 3% of running jobs as counting as an
            // increase of 200%, which would likely be significant, when it makes up only a small fraction of all the
            // work currently being done.
            //
            // This deliberately fails to detect a gradual change in job profile. If a job goes from 5 to 7 to 10 to 12
            // to 15 to 20% of total jobs over several iterations, it may at no point hit a (for example) 10% increase
            // threshold, but a gradual increase like this should be handled by existing mechanisms. We are only trying
            // to detect sudden changes in job profiles with this code.
            $jobIncreases = [];
            foreach ($targetCounts as $name => $count) {
                $targetPercent = $count / max($targetTotal, 1);
                $runningPercent = ($runningCounts[$name] ?? 0) / max($runningTotal, 1);
                if ($runningPercent + $profileChangeThreshold < $targetPercent) {
                    $jobIncreases[$name] = ['from' => $runningPercent, 'to' => $targetPercent];
                }
            }
            if (count($jobIncreases)) {
                $logger->info('[AIMD] Job profile changed, increases: ', $jobIncreases);
            }

            foreach ($jobsToRun as $job) {
                $jobParts = explode('?', $job['name']);
                $extraParams = count($jobParts) > 1 ? $jobParts[1] : null;
                $job['name'] = $jobParts[0];
                $workerName = explode('/', $job['name'])[1];
                $workerFilename = $workerPath."/$workerName.php";

                // Preserve the dequeued data so Bedrock can detect changes made while the worker is running.
                $expectedData = $job['expectedData'] ?? null;
                $stats->timer('bedrockJob.lateBy.'.$job['name'], (time() - strtotime($job['nextRun'])) * 1000);
                if (file_exists($workerFilename)) {
                    // The file seems to exist -- fork it so we can run it.
                    //
                    // Note: By explicitly ignoring SIGCHLD we tell the kernel to
                    //       "reap" finished child processes automatically, rather
                    //       than creating "zombie" processes.  (We don't care
                    //       about the child's exit code, so we have no use for the
                    //       zombie process.)
                    $logger->info('Forking and running a worker.', [
                        'workerFileName' => $workerFilename,
                        'jobID' => $job['jobID'],
                    ]);

                    // Do the fork
                    pcntl_signal(SIGCHLD, SIG_IGN);
                    $pid = $stats->benchmark('bedrockWorkerManager.fork', function () { return pcntl_fork(); });
                    if ($pid == -1) {
                        // Something went wrong, couldn't fork
                        $errorMessage = pcntl_strerror(pcntl_get_last_error());
                        throw new Exception("Unable to fork because '$errorMessage', aborting.");
                    } elseif ($pid == 0) {
                        // We are the child process. Restore the signal handlers for SIGCHLD and SIGTERM to their
                        // default behavior, so SIGTERM stops the worker.
                        pcntl_signal(SIGCHLD, SIG_DFL);
                        pcntl_signal(SIGTERM, SIG_DFL);

                        // Get a new localDB handle
                        $localDB = new LocalDB($pathToDB, $logger, $stats);
                        $localDB->open();

                        // Track each job that we've successfully forked
                        $myPid = getmypid();
                        $localJobID = 0;
                        if ($enableLoadHandler) {
                            $safeJobName = SQLite3::escapeString($job['name']);
                            $safeRetryAfter = SQLite3::escapeString($job['retryAfter'] ?? '');
                            $jobStartTime = microtime(true);
                            $localDB->write("INSERT INTO localJobs (jobID, jobName, started, workerPID, retryAfter) VALUES ({$job['jobID']}, '$safeJobName', '$jobStartTime', $myPid, '$safeRetryAfter');");
                            $localJobID = $localDB->getLastInsertedRowID();
                        }

                        // We forked, so we need to make sure the bedrock client opens new sockets inside this for,
                        // instead of reusing the ones created by the parent process. But we also want to make sure we
                        // keep the same commitCount because we need the finishJob call below to run in a server that has
                        // the commit of the GetJobs call above or the job we are trying to finish might be in QUEUED state.
                        $commitCount = Client::getInstance()->commitCount;
                        /* @phan-suppress-next-line PhanTypeMismatchDimFetch */
                        Client::clearInstancesAfterFork($job['data']['_commitCounts'] ?? []);
                        $bedrock = Client::getInstance();
                        $bedrock->commitCount = $commitCount;
                        $jobs = new Jobs($bedrock);

                        // For each child PID, we need a fresh random seed to prevent duplicate "random" numbers generated.
                        // Otherwise similar jobs run in the same BWM batch that call rand() will return the same result.
                        mt_srand();

                        // If we are using a global REQUEST_ID, reset it to indicate this is a new process.
                        if (isset($GLOBALS['REQUEST_ID'])) {
                            // Reset the REQUEST_ID and re-log the line so we see
                            // it when searching for either the parent and child
                            // REQUEST_IDs.
                            $GLOBALS['REQUEST_ID'] = substr(str_replace(['+', '/'], 'x', base64_encode(openssl_random_pseudo_bytes(6))), 0, 6); // random 6 character ID
                        }
                        $logger->info('Fork succeeded, child process, running job', [
                            'name' => $job['name'],
                            'id' => $job['jobID'],
                            'extraParams' => $extraParams,
                            'pid' => $myPid,
                        ]);
                        $stats->counter('bedrockJob.create.'.$job['name']);

                        // Include the worker now (not in the parent thread) such
                        // that we automatically pick up new versions over the
                        // worker without needing to restart the parent.
                        include_once $workerFilename;
                        if ($enableLoadHandler && isIdempotentWorker($workerName)) {
                            $localDB->write("UPDATE localJobs SET idempotent = 1 WHERE localJobID = $localJobID;");
                        }
                        $stats->benchmark('bedrockJob.finish.'.$job['name'], function () use ($workerName, $bedrock, $jobs, $job, $expectedData, $extraParams, $logger, $localDB, $enableLoadHandler, $localJobID, $stats, $jobStartTime) {
                            $worker = new $workerName($bedrock, $job);

                            // Open the DB connection after the fork in the child process.
                            try {
                                if (!$worker->getParam('mockRequest')) {
                                    // Run the worker.  If it completes successfully, finish the job.
                                    $worker->run();

                                    // Success
                                    $logger->info('Job completed successfully, exiting.', [
                                        'name' => $job['name'],
                                        'id' => $job['jobID'],
                                        'extraParams' => $extraParams,
                                    ]);
                                } else {
                                    $logger->info('Mock job, not running and marking as finished.', [
                                        'name' => $job['name'],
                                        'id' => $job['jobID'],
                                        'extraParams' => $extraParams,
                                    ]);
                                }

                                try {
                                    $jobs->retryWhileOverloaded('FinishJob', (int) $job['jobID'], fn () => $jobs->finishJob((int) $job['jobID'], $worker->getData(), $expectedData));
                                } catch (DoesNotExist $e) {
                                    // Job does not exist, but we know it had to exist because we were running it, so
                                    // we assume this is happening because we retried the command in a different server
                                    // after the first server actually ran the command (but we lost the response).
                                    $logger->info('Failed to FinishJob we probably retried the command so it is safe to ignore', ['job' => $job, 'exception' => $e]);
                                } catch (IllegalAction $e) {
                                    // IllegalAction is returned when we try to finish a job not in RUNNING state (child
                                    // jobs are put in FINISHED state when they are finished), which can happen if we
                                    // retried the command in a different server after the first server actually ran the
                                    // command (but we lost the response).
                                    $logger->info('Failed to FinishJob we probably retried the command on a child job so it is safe to ignore', ['job' => $job, 'exception' => $e]);
                                } catch (ConnectionFailure|TimeoutError $e) {
                                    // The job did its work, so we don't fail it just because Bedrock could not be reached
                                    logJobOutcomeError($logger, $job, 'FinishJob', $e);
                                } catch (BedrockError $e) {
                                    if (!$job['retryAfter']) {
                                        throw $e;
                                    }
                                    $logger->info('Could not call finishJob successfully, but job has retryAfter, so not failing the job and letting it be processed again');
                                }
                            } catch (RetryableException $e) {
                                // Worker had a recoverable failure; retry again later.
                                $logger->info('Job could not complete, retrying.', [
                                    'name' => $job['name'],
                                    'id' => $job['jobID'],
                                    'extraParams' => $extraParams,
                                    'exception' => $e,
                                ]);
                                try {
                                    $jobs->retryWhileOverloaded('RetryJob', (int) $job['jobID'], fn () => $jobs->retryJob((int) $job['jobID'], $e->getDelay(), $worker->getData(), $e->getName(), $e->getNextRun(), null, $e->getIgnoreRepeat(), $expectedData));
                                } catch (IllegalAction|DoesNotExist $e) {
                                    // IllegalAction is returned when we try to finish a job that's not RUNNING, this
                                    // can happen if we retried the command in a different server
                                    // after the first server actually ran the command (but we lost the response).
                                    $logger->info('Failed to RetryJob we probably retried the command so it is safe to ignore', ['job' => $job, 'exception' => $e]);
                                } catch (BedrockError $e) {
                                    logJobOutcomeError($logger, $job, 'RetryJob', $e);
                                }
                            } catch (Throwable $e) {
                                $logger->alert('Job failed with errors, exiting.', [
                                    'name' => $job['name'],
                                    'id' => $job['jobID'],
                                    'extraParams' => $extraParams,
                                    'exception' => $e,
                                ]);
                                // Worker had a fatal error -- mark as failed.
                                try {
                                    $jobs->retryWhileOverloaded('FailJob', (int) $job['jobID'], fn () => $jobs->failJob((int) $job['jobID'], $expectedData));
                                } catch (IllegalAction|DoesNotExist $e) {
                                    // IllegalAction is returned when we try to finish a job that's not RUNNING, this
                                    // can happen if we retried the command in a different server
                                    // after the first server actually ran the command (but we lost the response).
                                    $logger->info('Failed to FailJob we probably retried a repeat command so it is safe to ignore', ['job' => $job, 'exception' => $e]);
                                } catch (BedrockError $e) {
                                    logJobOutcomeError($logger, $job, 'FailJob', $e);
                                }
                            } finally {
                                if ($enableLoadHandler) {
                                    $time = microtime(true);
                                    $jobDuration = $time - $jobStartTime;
                                    if ($jobDuration > 60) {
                                        $logger->notice('Job took longer than 1 minute', ['name' => $job['name'], 'jobID' => $job['jobID'], 'duration' => $jobDuration]);
                                    }
                                    $stats->benchmark('bedrockWorkerManager.db.write.update', function () use ($localDB, $localJobID, $time) {
                                        $localDB->write("UPDATE localJobs SET ended=$time WHERE localJobID=$localJobID;");
                                    });
                                    $localDB->close();
                                }
                            }
                        });

                        // The forked worker process is all done.
                        $stats->counter('bedrockJob.finish.'.$job['name']);
                        exit(1);
                    }
                    // Otherwise we are the parent thread -- continue execution
                    $logger->info('Successfully ran job', [
                        'name' => $job['name'],
                        'id' => $job['jobID'],
                        'pid' => $pid,
                    ]);
                } else {
                    // No worker for this job
                    $logger->warning('No worker found, ignoring', ['jobName' => $job['name']]);
                    $jobs->failJob((int) $job['jobID'], $expectedData);
                }
            }
        } elseif ($response['code'] == 303) {
            $logger->info('No job found, retrying.');
        } else {
            $logger->warning('Failed to get job');
        }
    }
} catch (Throwable $e) {
    $message = $e->getMessage();
    $logger->alert('BedrockWorkerManager.php exited abnormally', ['exception' => $e]);
    echo "Error: $message\r\n";
}

$logger->info('Stopped BedrockWorkerManager, will not wait for children');

/**
 * Logs a Bedrock error that stopped FinishJob, RetryJob, or FailJob from saving the job's outcome. Bedrock only gives a
 * RUNNING job to another worker when it has retryAfter, so a job without it stays RUNNING until someone requeues it.
 */
function logJobOutcomeError(LoggerInterface $logger, array $job, string $method, BedrockError $e): void
{
    if ($job['retryAfter']) {
        $logger->info('Could not save the job outcome, but job has retryAfter, so letting it be processed again', [
            'name' => $job['name'],
            'id' => $job['jobID'],
            'command' => $method,
            'exception' => $e,
        ]);
        return;
    }
    $logger->alert("{$job['name']} Job stuck in RUNNING due to a Bedrock error", [
        'id' => $job['jobID'],
        'command' => $method,
        'exception' => $e,
    ]);
}

/**
 * Adds the columns that this version of BWM writes to a localJobs table that an older version created.
 */
function addMissingLocalJobsColumns(LocalDB $localDB): void
{
    $columnNames = array_column($localDB->readAll('PRAGMA table_info(localJobs);'), 1);
    if (!in_array('idempotent', $columnNames, true)) {
        $localDB->write('ALTER TABLE localJobs ADD COLUMN idempotent integer NOT NULL DEFAULT 0 CHECK (idempotent IN (0, 1));');
    }
}

/**
 * Whether the worker class declares `const IS_IDEMPOTENT = true;`. An idempotent job is safe to kill at any point and
 * run again from the start, with no duplicate side effects from the partial run, so infrastructure such as
 * gracefulAppStop.sh may kill it and requeue it to drain a host.
 */
function isIdempotentWorker(string $workerName): bool
{
    return defined("$workerName::IS_IDEMPOTENT") && constant("$workerName::IS_IDEMPOTENT") === true;
}

/**
 * Whether the process with this PID runs this script. Each BWM worker is a fork of this script, so its command line names
 * this script. After a worker exits, the kernel can give its PID to a new, unrelated process, so this treats a PID whose
 * command line does not name this script as an exited worker.
 */
function isBedrockWorkerManagerProcess(int $pid): bool
{
    $commandLine = @file_get_contents("/proc/$pid/cmdline");
    return $commandLine !== false && strpos($commandLine, basename(__FILE__)) !== false;
}

/**
 * Deletes the open rows of jobs whose worker process no longer exists, such as a worker that was killed before it could
 * set `ended`. Checks only rows older than ACTIVE_JOB_MAX_AGE_SECONDS, because the load handler ignores them.
 */
function deleteJobsOfDeadWorkers(LocalDB $localDB, LoggerInterface $logger): void
{
    $rows = $localDB->readAll('SELECT localJobID, workerPID, jobName FROM localJobs WHERE ended IS NULL AND started < '.(microtime(true) - ACTIVE_JOB_MAX_AGE_SECONDS).';');
    foreach ($rows as [$localJobID, $workerPID, $jobName]) {
        if (isBedrockWorkerManagerProcess(intval($workerPID))) {
            continue;
        }
        $logger->info('Deleting the open job of a worker that no longer exists', ['localJobID' => $localJobID, 'workerPID' => $workerPID, 'jobName' => $jobName]);
        $localDB->write('DELETE FROM localJobs WHERE localJobID = '.intval($localJobID).';');
    }
}

/**
 * Stops a running BWM and waits for its workers, for use as the service's ExecStop. Sends SIGTERM to the BWM at $mainPID
 * so it starts no new jobs, then waits for it to exit and for its workers to finish. After $killAfterSeconds, sends
 * SIGTERM to each worker whose job Bedrock can run again, and SIGKILL $killGraceSeconds later: a job with retryAfter,
 * which Bedrock retries, or an idempotent job, which this requeues. Waits for all other jobs to finish. Deletes the
 * open rows of the killed jobs, so the next BWM does not count them as running.
 *
 * Systemd gives ExecStop an empty $MAINPID when BWM already exited on its own, such as after a change to its version
 * watch file. That BWM's workers keep running while the next BWM starts, so there is nothing to stop.
 */
function gracefulStop(int $mainPID, string $pathToDB, LoggerInterface $logger, $stats, Jobs $jobs, int $killAfterSeconds, int $killGraceSeconds): void
{
    if ($mainPID <= 0) {
        $logger->info('[gracefulStop] BWM already exited, so its workers keep running');
        return;
    }
    if (isBedrockWorkerManagerProcess($mainPID)) {
        $logger->info('[gracefulStop] Stopping BWM', ['mainPID' => $mainPID]);
        posix_kill($mainPID, SIGTERM);
    }
    if (!file_exists($pathToDB)) {
        $logger->info('[gracefulStop] No job DB, so BWM ran without --enableLoadHandler and its workers keep running', ['pathToDB' => $pathToDB]);
        return;
    }

    // A worker that BWM forked just before it stopped writes its row within milliseconds.
    sleep(1);
    $localDB = new LocalDB($pathToDB, $logger, $stats);
    $localDB->open();

    // Poll the job DB once a second until BWM exited and no worker is running a job. BWM forks the jobs of its last
    // GetJobs before it exits, so this waits for BWM to see those workers too. Each pass first cleans up the jobs of
    // workers that a signal from an earlier pass stopped.
    $startTime = time();
    $termSent = false;
    $killSent = false;
    $killedJobs = [];
    $lastLogTime = 0;

    // This loop has no time limit or max loops on purpose. It never kills a job that Bedrock cannot run again, and a
    // killed worker can stay alive, such as in uninterruptible IO. BWM waits for those workers so it never abandons
    // their jobs, and the service sets TimeoutStopSec=infinity so systemd waits too.
    while (true) {
        $liveJobs = getLiveWorkerJobs($localDB);
        cleanUpKilledJobs($localDB, $jobs, $logger, $killedJobs, $liveJobs);
        $isBedrockWorkerManagerRunning = isBedrockWorkerManagerProcess($mainPID);
        if (!$liveJobs && !$isBedrockWorkerManagerRunning) {
            break;
        }

        // Only stop a worker when Bedrock can run its job again. Send SIGTERM first so the worker can exit cleanly,
        // then SIGKILL after the grace period to stop a worker that ignores SIGTERM. Each signal goes out once.
        $waitedSeconds = time() - $startTime;
        $killableJobs = array_filter($liveJobs, function (array $job) {
            return $job['retryAfter'] !== '' || $job['idempotent'];
        });
        if (!$killSent && $waitedSeconds >= $killAfterSeconds + $killGraceSeconds) {
            signalWorkers($killableJobs, SIGKILL, $logger, $killedJobs);
            $killSent = true;
        } elseif (!$termSent && $waitedSeconds >= $killAfterSeconds) {
            signalWorkers($killableJobs, SIGTERM, $logger, $killedJobs);
            $termSent = true;
        }

        // Log the jobs still running every 10 seconds, so a slow stop shows which jobs it waits on.
        if (time() - $lastLogTime >= 10) {
            $logger->info('[gracefulStop] Waiting for BWM to exit and workers to finish', ['waitedSeconds' => $waitedSeconds, 'isBedrockWorkerManagerRunning' => $isBedrockWorkerManagerRunning, 'jobsByWorkerPID' => $liveJobs]);
            $lastLogTime = time();
        }
        sleep(1);
    }
    $localDB->close();
    $logger->info('[gracefulStop] All workers finished', ['waitedSeconds' => time() - $startTime]);
}

/**
 * Returns the current job of each live worker, keyed by worker PID. A worker runs one job, so its newest row is its
 * current job. Older rows with the same PID belong to a dead worker whose PID the kernel gave to a new worker.
 *
 * @return array<int, array{localJobID: int, jobID: int, jobName: string, retryAfter: string, idempotent: bool}>
 */
function getLiveWorkerJobs(LocalDB $localDB): array
{
    $rows = $localDB->readAll('SELECT workerPID, localJobID, jobID, jobName, retryAfter, idempotent FROM localJobs
        WHERE ended IS NULL AND localJobID IN (SELECT MAX(localJobID) FROM localJobs GROUP BY workerPID);');
    $liveJobs = [];
    foreach ($rows as [$workerPID, $localJobID, $jobID, $jobName, $retryAfter, $idempotent]) {
        if (isBedrockWorkerManagerProcess(intval($workerPID))) {
            $liveJobs[intval($workerPID)] = [
                'localJobID' => intval($localJobID),
                'jobID' => intval($jobID),
                'jobName' => (string) $jobName,
                'retryAfter' => (string) $retryAfter,
                'idempotent' => intval($idempotent) === 1,
            ];
        }
    }
    return $liveJobs;
}

/**
 * Sends $signal to the worker of each job, and records the jobs in $killedJobs, keyed by worker PID.
 *
 * @param array<int, array{localJobID: int, jobID: int, jobName: string, retryAfter: string, idempotent: bool}> $jobsByPID
 * @param array<int, array{localJobID: int, jobID: int, jobName: string, retryAfter: string, idempotent: bool}> $killedJobs
 */
function signalWorkers(array $jobsByPID, int $signal, LoggerInterface $logger, array &$killedJobs): void
{
    foreach ($jobsByPID as $workerPID => $job) {
        $logger->info('[gracefulStop] Stopping worker', ['signal' => $signal, 'workerPID' => $workerPID, 'job' => $job]);
        posix_kill($workerPID, $signal);
        $killedJobs[$workerPID] = $job;
    }
}

/**
 * Cleans up the jobs whose killed worker exited without ending the job. Requeues the idempotent jobs without retryAfter,
 * so Bedrock runs them again from the start; Bedrock retries a job with retryAfter on its own. Deletes the open row of
 * each of those jobs, because the load handler of the next BWM counts an open row as a running job.
 *
 * @param array<int, array{localJobID: int, jobID: int, jobName: string, retryAfter: string, idempotent: bool}> $killedJobs
 * @param array<int, array{localJobID: int, jobID: int, jobName: string, retryAfter: string, idempotent: bool}> $liveJobs
 */
function cleanUpKilledJobs(LocalDB $localDB, Jobs $jobs, LoggerInterface $logger, array &$killedJobs, array $liveJobs): void
{
    foreach ($killedJobs as $workerPID => $job) {
        if (isset($liveJobs[$workerPID])) {
            continue;
        }
        unset($killedJobs[$workerPID]);
        $row = $localDB->read('SELECT ended FROM localJobs WHERE localJobID = '.$job['localJobID'].';');
        if (!$row || $row[0] !== null) {
            continue;
        }
        if ($job['idempotent'] && $job['retryAfter'] === '') {
            try {
                $jobs->requeueJobs([$job['jobID']]);
                $logger->info('[gracefulStop] Requeued killed idempotent job', ['job' => $job]);
            } catch (Throwable $e) {
                $logger->alert('[gracefulStop] Failed to requeue killed idempotent job, so it stays RUNNING', ['job' => $job, 'exception' => $e]);
            }
        }
        $localDB->write('DELETE FROM localJobs WHERE localJobID = '.$job['localJobID'].';');
        $logger->info('[gracefulStop] Deleted the open row of killed job', ['job' => $job]);
    }
}

/**
 * Determines whether or not we call GetJob and try to start a new job
 *
 * @return int How many jobs it is safe to queue.
 */
function getNumberOfJobsToQueue(): int
{
    global $backoffThreshold,
    $doubleBackoffPreventionIntervalFraction,
    $enableLoadHandler,
    $intervalDurationSeconds,
    $jobsToAddPerSecond,
    $lastBackoff,
    $lastRun,
    $localDB,
    $logger,
    $maxJobsForSingleRun,
    $minSafeJobs,
    $multiplicativeDecreaseFraction,
    $target;

    // Allow for disabling of the load handler.
    if (!$enableLoadHandler) {
        $logger->info('[AIMD] Load handler not enabled, scheduling max jobs.', ['maxJobsForSingleRun' => $maxJobsForSingleRun]);

        return $maxJobsForSingleRun;
    }
    $now = microtime(true);

    // Following line is only for testing.
    // $secondElapsed = (intval($now) === intval($lastRun)) ? 0 : intval($now);

    // Get timing info for the last two intervals.
    $timeSinceLastRun = $now - $lastRun;
    $lastRun = $now;
    $oneIntervalAgo = $now - $intervalDurationSeconds;
    $twoIntervalsAgo = $oneIntervalAgo - $intervalDurationSeconds;

    // Look up how many jobs are currently in progress.
    $numActive = intval($localDB->read('SELECT COUNT(*) FROM localJobs WHERE ended IS NULL AND started >= '.($now - ACTIVE_JOB_MAX_AGE_SECONDS).';')[0]);

    // Look up how many jobs we've finished recently.
    $lastIntervalData = $localDB->read('SELECT COUNT(*), AVG(ended - started) FROM localJobs WHERE ended IS NOT NULL AND ended > '.$oneIntervalAgo.';');
    $lastIntervalCount = $lastIntervalData[0];
    $lastIntervalAverage = floatval($lastIntervalData[1]);

    $previousIntervalData = $localDB->read('SELECT COUNT(*), AVG(ended - started) FROM localJobs WHERE ended IS NOT NULL AND ended > '.$twoIntervalsAgo.' AND ended < '.$oneIntervalAgo.';');
    $previousIntervalCount = $previousIntervalData[0];
    $previousIntervalAverage = floatval($previousIntervalData[1]);

    // Following block is only for testing.
    // if ($secondElapsed) {
    //     echo "$secondElapsed, $numActive, $target, $lastIntervalAverage\n";
    // }

    // Delete old stuff.
    $localDB->write('DELETE FROM localJobs WHERE ended IS NOT NULL AND ended < '.$twoIntervalsAgo.';');

    // If we don't have enough data, we'll return a value based on the current target and active job count.
    if ($lastIntervalCount === 0) {
        $logger->info('[AIMD] No jobs finished this interval, returning default value.', ['minSafeJobs' => $minSafeJobs, 'returnValue' => max($target - $numActive, 0)]);

        return intval(max($target - $numActive, 0));
    } elseif ($previousIntervalCount === 0) {
        $logger->info('[AIMD] No jobs finished previous interval, returning default value.', ['minSafeJobs' => $minSafeJobs, 'returnValue' => max($target - $numActive, 0)]);

        return intval(max($target - $numActive, 0));
    }

    // Update our target. If the last interval average run time exceeds the previous one by too much, back off.
    // Options:
    // 1. Make intervalDurationSeconds longer for more data to average.
    // 2. Make backoffThreshold higher (this seems riskier)
    // 3. Back off by less (increase multiplicativeDecreaseFraction closer to 1).
    //
    // Possibly helpful ideas:
    // Log the count and type of jobs used to calculate lastIntervalData and previousIntervalData.
    // Also log the times for each type of job.
    //
    // Just knowing the count of completed jobs in the previous intervals is interesting. If it's a very small number
    // of jobs, a high degree of variability is expected.
    if ($lastIntervalAverage > ($previousIntervalAverage * $backoffThreshold)) {
        // Skip backoff if we've done so too recently in the past. (within 10 seconds by default)
        if ($lastBackoff < $now - ($intervalDurationSeconds * $doubleBackoffPreventionIntervalFraction)) {
            $target = max($target * $multiplicativeDecreaseFraction, $minSafeJobs);
            $lastBackoff = $now;
            $logger->info('[AIMD] Backing off jobs target.', [
                'target' => $target,
                'lastIntervalAverage' => $lastIntervalAverage,
                'previousIntervalAverage' => $previousIntervalAverage,
                'backoffThreshold' => $backoffThreshold,
            ]);
        }
    } else {
        // Otherwise, slowly ramp up. Increase by $jobsToAddPerSecond every second, except don't increase past 2x the
        // number of currently running jobs.
        if (($target + $timeSinceLastRun * $jobsToAddPerSecond) < $numActive * 2) {
            // Ok, we're running at least half this many jobs, we can increment.
            $target += $timeSinceLastRun * $jobsToAddPerSecond;
        }
        $logger->info('[AIMD] Congestion Avoidance, incrementing target', ['target' => $target]);
    }

    // Now we know how many jobs we want to be running, and how many are running, so we can return the difference.
    $numJobsToRun = intval(max($target - $numActive, 0));
    $logger->info('[AIMD] Found number of jobs to run.', [
        'numJobsToRun' => $numJobsToRun,
        'target' => $target,
        'numActive' => $numActive,
        'lastIntervalAverage' => $lastIntervalAverage,
        'previousIntervalAverage' => $previousIntervalAverage,
        'lastIntervalCount' => $lastIntervalCount,
        'previousIntervalCount' => $previousIntervalCount,
        'timeSinceLastRun' => $timeSinceLastRun,
    ]);

    return $numJobsToRun;
}

/**
 * Watch a version file that will cause us to automatically shut
 * down if it changes.  This enables triggering a restart if new
 * PHP is deployed.
 *
 * Note: php's filemtime results are cached, so we need to clear
 *       that cache or we'll be getting a stale modified time.
 *
 * @param Expensify\Bedrock\Stats\StatsInterface $stats
 */
function checkVersionFile(string $versionWatchFile, int $versionWatchFileTimestamp, $stats): bool
{
    return $stats->benchmark('bedrockWorkerManager.checkVersionFile', function () use ($versionWatchFile, $versionWatchFileTimestamp) {
        clearstatcache(true, $versionWatchFile);
        $newVersionWatchFileTimestamp = ($versionWatchFile && file_exists($versionWatchFile)) ? filemtime($versionWatchFile) : false;
        $versionChanged = $versionWatchFile && $newVersionWatchFileTimestamp !== $versionWatchFileTimestamp;

        return $versionChanged;
    });
}

/**
 * Watch for an ADMIN_DOWN file that can be touched. If in place, we
 * will not spawn new child processes until it has been removed.
 *
 * @param Expensify\Bedrock\Stats\StatsInterface $stats
 */
function adminDownStatusEnabled($stats): bool
{
    return $stats->benchmark('bedrockWorkerManager.adminDownStatusEnabled', function () {
        clearstatcache(true, Jobs::ADMIN_DOWN_FILE_LOCATION);
        return file_exists(Jobs::ADMIN_DOWN_FILE_LOCATION);
    });
}
