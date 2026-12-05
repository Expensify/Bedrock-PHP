<?php

namespace Expensify\Bedrock;

use Exception;
use Expensify\Bedrock\Exceptions\ConnectionFailure;
use Expensify\Bedrock\Exceptions\Jobs\DoesNotExist;
use Expensify\Bedrock\Exceptions\Jobs\GenericError;
use Expensify\Bedrock\Exceptions\Jobs\IllegalAction;
use Expensify\Bedrock\Exceptions\Jobs\MalformedAttribute;
use Expensify\Bedrock\Exceptions\Jobs\SqlFailed;
use Expensify\Bedrock\Exceptions\TimeoutError;
use stdClass;

/**
 * Encapsulates the built-in Jobs plugin to Bedrock.
 *
 * @see https://github.com/Expensify/Bedrock/blob/master/plugins/Jobs.md
 */
class Jobs extends Plugin
{
    /**
     * Date format for $firstRun.
     *
     * @var string
     */
    public const DATE_FORMAT = 'Y-m-d H:i:s';

    /**
     * State of a job that is currently running.
     *
     * @var string
     */
    public const STATE_RUNNING = 'RUNNING';

    /**
     * State of a job that is currently in the runqueued state.
     */
    public const STATE_RUNQUEUED = 'RUNQUEUED';

    /**
     * State of a job that is currently queued.
     *
     * @var string
     */
    public const STATE_QUEUED = 'QUEUED';

    /**
     * State of a job that is currently cancelled.
     *
     * @var string
     */
    public const STATE_CANCELLED = 'CANCELLED';

    /**
     * 'Connection' header option to wait for a response.
     *
     * @var string
     */
    public const CONNECTION_WAIT = 'wait';

    /**
     * 'Connection' header option to forget and not wait for a response.
     *
     * @var string
     */
    public const CONNECTION_FORGET = 'forget';

    /**
     * Constant for the high priority.
     */
    public const PRIORITY_HIGH = 1000;

    /**
     * Constant for the medium priority.
     */
    public const PRIORITY_MEDIUM = 500;

    /**
     * Constant for the low priority.
     */
    public const PRIORITY_LOW = 0;

    /**
     * Constant for the minimum priority.
     */
    public const PRIORITY_0 = 0;

    /**
     * Constant for the low priority.
     */
    public const PRIORITY_250 = 250;

    /**
     * Constant for the medium priority.
     */
    public const PRIORITY_500 = 500;

    /**
     * Constant for the high priority.
     */
    public const PRIORITY_750 = 750;

    /**
     * Constant for the higher priority.
     */
    public const PRIORITY_850 = 850;

    /**
     * Constant for the maximum priority.
     */
    public const PRIORITY_1000 = 1000;

    /**
     * Constant for the location of the file to look for to disable processing
     * new jobs.
     */
    public const ADMIN_DOWN_FILE_LOCATION = '/var/tmp/ADMIN_DOWN';

    /**
     * Seconds to wait before each retry of a job-outcome call. The circuit breaker stays open for 10 seconds by
     * default, so the later retries run after it closes.
     */
    public const OVERLOAD_RETRY_DELAYS = [5, 10, 15];

    /**
     * Calls the Jobs plugin.
     *
     * @param string $method  Method to call
     * @param array  $headers Headers to send
     * @param string $body    Body of the request
     *
     * @return array
     *
     * @throws DoesNotExist
     * @throws IllegalAction
     * @throws MalformedAttribute
     * @throws SqlFailed
     * @throws GenericError
     */
    public function call($method, $headers = [], $body = '')
    {
        // If we ever pass an empty array as data, PHP will json encode it as an array, but data expects an object and
        // will generate a warning if it receives an array, so we pass an stdClass, which will get encoded as object
        if (isset($headers['data']) && is_array($headers['data']) && empty($headers['data'])) {
            $headers['data'] = new stdClass();
        }

        $this->client->getStats()->counter('bedrockJob.call.'.$method);
        $response = $this->client->getStats()->benchmark('bedrock.jobs.'.$method, function () use ($method, $headers, $body) {
            return $this->client->call($method, $headers, $body);
        });

        $job = $headers['name'] ?? $headers['jobID'] ?? null;
        $responseCode = $response['code'] ?? null;
        $codeLine = $response['codeLine'] ?? null;

        $this->client->getStats()->counter('bedrockJob.call.response.'.$method.$responseCode);

        if ($responseCode === 402) {
            throw new MalformedAttribute("Malformed attribute. Job :$job, message: $codeLine");
        }

        if ($responseCode === 404) {
            throw new DoesNotExist("Job $job does not exist");
        }

        if ($responseCode === 405) {
            throw new IllegalAction("Cannot perform `$method` on job $job");
        }

        if ($responseCode === 502) {
            throw new SqlFailed("SQL failed for job $job: {$codeLine}");
        }

        // 202 code is a successful job creation using the "Connection: forget" header
        if (!in_array($responseCode, [200, 202])) {
            throw new GenericError("Generic error for job $job");
        }

        return $response;
    }

    /**
     * Schedules a new job, optionally in the future, optionally to repeat.
     *
     * @param string      $name
     * @param array|null  $data               (optional)
     * @param string|null $firstRun           (optional)
     * @param string|null $repeat             (optional) see https://github.com/Expensify/Bedrock/blob/master/plugins/Jobs.md#repeat-syntax
     * @param bool|null   $unique             (optional) Do we want only one job with this name to exist?
     * @param int|null    $priority           (optional) Specify a job priority. Jobs with higher priorities will be run first.
     * @param int|null    $parentJobID        (optional) Specify this job's parent job.
     * @param string|null $connection         (optional) Specify 'Connection' header using constants defined in this class.
     * @param string|null $retryAfter         (optional) Specify after what time in RUNNING this job should be retried (same syntax as repeat)
     * @param bool        $overwrite          (optional) Only applicable when unique is is true. When set to true it will overwrite the existing job with the new jobs data
     * @param bool        $rerunIfDataChanged (optional) Requeue when an enqueue changes a running job's data. Requires unique and overwrite; cannot own child jobs.
     *
     * @return array Containing "jobID"
     */
    public function createJob($name, $data = null, $firstRun = null, $repeat = null, $unique = false, $priority = self::PRIORITY_MEDIUM, $parentJobID = null, $connection = self::CONNECTION_WAIT, $retryAfter = null, bool $overwrite = true, bool $rerunIfDataChanged = false)
    {
        $this->client->getLogger()->info('Create job', ['name' => $name]);
        $commitCounts = Client::getCommitCounts();

        $response = $this->call(
            'CreateJob',
            [
                'name' => $name,
                'data' => array_merge($data ?? [], count($commitCounts) ? ['_commitCounts' => $commitCounts] : []),
                'firstRun' => $firstRun,
                'repeat' => $repeat,
                'unique' => $unique,
                'jobPriority' => $priority,
                'parentJobID' => $parentJobID,
                'Connection' => $connection,
                // If the name of the job has to be unique, Bedrock will return any existing job that exists with the
                // given name instead of making a new one, which essentially makes the command idempotent.
                'idempotent' => $unique,
                'retryAfter' => $retryAfter,
                'overwrite' => $overwrite,
                'rerunIfDataChanged' => $rerunIfDataChanged,
            ]
        );

        $this->client->getLogger()->info('Job created', ['name' => $name, 'id' => $response['body']['jobID'] ?? null]);

        return $response;
    }

    /**
     * Schedules a list of jobs.
     *
     * @param array  $jobs       JSON array containing each job. Each job should include the same parameters as jobs defined in CreateJob, including optional rerunIfDataChanged
     * @param string $connection (optional) Specify 'Connection' header using constants defined in this class.
     *
     * @return array - contain the jobIDs with the unique identifier of the created jobs
     */
    public function createJobs(array $jobs, string $connection = self::CONNECTION_WAIT): array
    {
        $this->client->getLogger()->info('Create jobs', ['jobs' => $jobs]);

        // We renamed the `priority` param to `jobPriority` because `priority` is a generic param of any bedrock command.
        foreach ($jobs as $i => $job) {
            if (isset($jobs[$i]['priority'])) {
                $jobs[$i]['jobPriority'] = $jobs[$i]['priority'];
                unset($jobs[$i]['priority']);
            }
        }

        // If the name of the job has to be unique, Bedrock will return any existing job that exists with the
        // given name instead of making a new one, which essentially makes the command idempotent.
        $areAllJobsUnique = true;
        $commitCounts = Client::getCommitCounts();
        foreach ($jobs as $i => $job) {
            $jobs[$i]['data'] = array_merge($jobs[$i]['data'] ?? [], count($commitCounts) ? ['_commitCounts' => $commitCounts] : []);
            $areAllJobsUnique = ($jobs[$i]['unique'] ?? false) && $areAllJobsUnique;
        }

        $response = $this->call(
            'CreateJobs',
            [
                'jobs' => $jobs,
                'idempotent' => $areAllJobsUnique,
                'Connection' => $connection,
            ],
        );

        $this->client->getLogger()->info('Jobs created', ['jobIDs' => $response['body']['jobIDs'] ?? null]);

        return $response;
    }

    /**
     * Waits for a match (if requested) and atomically dequeues exactly one job.
     *
     * @param string $name
     *
     * @return array Containing all job details, including an immutable expectedData JSON string for finishJob, retryJob, or failJob
     */
    public function getJob($name)
    {
        $headers = ['name' => $name];

        return $this->call('GetJob', $headers);
    }

    /**
     * Waits for a match (if requested) and atomically dequeues $numResults jobs.
     *
     * @return array Containing all job details, including an immutable expectedData JSON string per job for finishJob, retryJob, or failJob
     */
    public function getJobs(string $name, int $numResults, array $params = []): array
    {
        $headers = [
            'name' => $name,
            'numResults' => $numResults,
        ];

        $headers = array_merge($headers, $params);

        return $this->call('GetJobs', $headers);
    }

    /**
     * Updates the data associated with a job.
     *
     * @param int      $jobID
     * @param array    $data
     * @param string   $repeat   (optional) see https://github.com/Expensify/Bedrock/blob/master/plugins/Jobs.md#repeat-syntax
     * @param int|null $priority (optional) The new priority of the job
     *
     * @return array
     */
    public function updateJob($jobID, $data, $repeat = null, ?int $priority = null, ?string $nextRun = null)
    {
        $commitCounts = Client::getCommitCounts();
        return $this->call(
            'UpdateJob',
            [
                'jobID' => $jobID,
                'data' => array_merge($data ?? [], count($commitCounts) ? ['_commitCounts' => $commitCounts] : []),
                'repeat' => $repeat,
                'jobPriority' => $priority,
                'idempotent' => true,
                'nextRun' => $nextRun,
            ]
        );
    }

    /**
     * Marks a job as finished, which causes it to repeat if requested.
     *
     * @param int         $jobID
     * @param array|null  $data         (optional)
     * @param string|null $expectedData (optional) Pass the expectedData string from getJob/getJobs unchanged
     *
     * @return array
     */
    public function finishJob($jobID, $data = null, ?string $expectedData = null)
    {
        return $this->call(
            'FinishJob',
            [
                'jobID' => $jobID,
                'data' => $data,
                'idempotent' => true,
                'expectedData' => $expectedData,
            ]
        );
    }

    /**
     * Cancel a QUEUED, RUNQUEUED, FAILED job from a sibling.
     */
    public function cancelJob(int $jobID): array
    {
        return $this->call(
            'CancelJob',
            [
                'jobID' => $jobID,
            ]
        );
    }

    /**
     * Removes all trace of a job.
     *
     * @param int $jobID
     *
     * @return array
     */
    public function deleteJob($jobID)
    {
        return $this->call(
            'DeleteJob',
            [
                'jobID' => $jobID,
                'idempotent' => true,
            ]
        );
    }

    /**
     * Mark a job as failed.
     *
     * @param int         $jobID
     * @param string|null $expectedData (optional) Pass the expectedData string from getJob/getJobs unchanged
     *
     * @return array
     */
    public function failJob($jobID, ?string $expectedData = null)
    {
        return $this->call(
            'FailJob',
            [
                'jobID' => $jobID,
                'idempotent' => true,
                'expectedData' => $expectedData,
            ]
        );
    }

    /**
     * Retry a job. Job must be in a RUNNING state to be able to be retried.
     *
     * @param string|null $expectedData (optional) Pass the expectedData string from getJob/getJobs unchanged
     */
    public function retryJob(int $jobID, int $delay = 0, ?array $data = null, string $name = '', string $nextRun = '', ?int $priority = null, bool $ignoreRepeat = false, ?string $expectedData = null): array
    {
        return $this->call(
            'RetryJob',
            [
                'jobID' => $jobID,
                'delay' => $delay,
                'data' => $data,
                'name' => $name,
                'nextRun' => $nextRun,
                'idempotent' => true,
                'jobPriority' => $priority,
                'ignoreRepeat' => $ignoreRepeat,
                'expectedData' => $expectedData,
            ]
        );
    }

    /**
     * Bedrock checks the worker attempt and stored entry digests before it applies changes and requeues the job.
     * A null expectedSHA256 requires the entry to be absent.
     * A move checks the saved source digest and requires an empty destination.
     *
     * @param list<array{object: string, key: string, expectedSHA256: ?string, value?: mixed, moveFrom?: array{object: string, key: string, expectedSHA256: string}}> $changes
     */
    public function retryJobWithDataPatch(int $jobID, string $jobAttempt, array $changes, int $delay = 0, ?string $parkIfUnchanged = null): array
    {
        $headers = ['jobID' => $jobID, 'jobAttempt' => $jobAttempt, 'delay' => $delay, 'idempotent' => false];
        if ($parkIfUnchanged !== null) {
            $headers['parkIfUnchanged'] = $parkIfUnchanged;
        }

        return $this->call('RetryJobWithDataPatch', $headers, json_encode($changes, JSON_THROW_ON_ERROR));
    }

    /**
     * Runs a Jobs command, and runs it again while Bedrock rejects it without running it. Retrying is safe because Jobs
     * commands return 555 only before commit, and the client throws ConnectionFailure only when Bedrock did not run the
     * command, including when the circuit breaker is open and the request is never sent. If a retry lands
     * after an earlier attempt did commit, Bedrock rejects it with IllegalAction or DoesNotExist, which callers already
     * handle. Use only for Jobs commands: commands with postProcess can return 555 after they commit.
     *
     * @param string   $method Name of the Bedrock command that $call runs, for logging
     * @param callable $call   Runs the FinishJob, RetryJob, or FailJob call
     * @param int[]    $delays Seconds to wait before each retry
     *
     * @return mixed What $call returns
     *
     * @throws TimeoutError|ConnectionFailure When Bedrock still rejects the call after the last retry
     */
    public function retryWhileOverloaded(string $method, int $jobID, callable $call, array $delays = self::OVERLOAD_RETRY_DELAYS)
    {
        foreach ($delays as $retry => $delay) {
            try {
                return $call();
            } catch (TimeoutError|ConnectionFailure $e) {
                // Jitter the wait so children that failed together do not all retry at once and collide again.
                $delayMicros = random_int($delay * 500000, $delay * 1500000);
                $this->client->getLogger()->info("Bedrock did not run $method, retrying it", [
                    'jobID' => $jobID,
                    'retry' => $retry + 1,
                    'delay' => round($delayMicros / 1000000, 3),
                    'message' => $e->getMessage(),
                ]);
                usleep($delayMicros);
            }
        }

        return $call();
    }

    /**
     * Requeues a job back to QUEUED state. Updates the job name if provided as well.
     */
    public function requeueJobs(array $jobIDs, string $name = ''): array
    {
        return $this->call(
            'RequeueJobs',
            [
                'jobIDs' => implode(',', $jobIDs),
                'name' => $name,
                'idempotent' => true,
            ]
        );
    }

    /**
     * Query a job's info.
     * Bedrock will return:
     *     - 200 - OK
     *         . created - creation time of this job
     *         . jobID - unique ID of the job
     *         . state - One of QUEUED, RUNNING, FINISHED
     *         . name  - name of the actual job matched
     *         . nextRun - timestamp of next scheduled run
     *         . lastRun - timestamp it was last run
     *         . repeat - recurring description
     *         . data - JSON data associated with this job.
     *
     * @param int $jobID
     *
     * @return array|null
     */
    public function queryJob($jobID)
    {
        $bedrockResponse = $this->call(
            'QueryJob',
            [
                'jobID' => $jobID,
                'idempotent' => true,
            ]
        );

        return $bedrockResponse['body'] ?? null;
    }

    /**
     * Schedules a new job, optionally in the future, optionally to repeat.
     * Silently fails in case of an exception and logs the error.
     *
     * @param string      $name
     * @param array|null  $data               (optional)
     * @param string|null $firstRun           (optional)
     * @param string|null $repeat             (optional) see https://github.com/Expensify/Bedrock/blob/master/plugins/Jobs.md#repeat-syntax
     * @param bool        $unique             Do we want only one job with this name to exist?
     * @param int         $priority           (optional) Specify a job priority. Jobs with higher priorities will be run first.
     * @param int|null    $parentJobID        (optional) Specify this job's parent job.
     * @param string      $connection         (optional) Specify 'Connection' header using constants defined in this class.
     * @param string      $retryAfter         (optional) Specify after what time in RUNNING this job should be retried
     * @param bool        $overwrite          (optional) Only applicable when unique is is true. When set to true it will overwrite the existing job with the new jobs data
     * @param bool        $rerunIfDataChanged (optional) Requeue when an enqueue changes a running job's data. Requires unique and overwrite; cannot own child jobs.
     *
     * @return array Containing "jobID"
     */
    public static function queueJob($name, $data = null, $firstRun = null, $repeat = null, $unique = false, $priority = self::PRIORITY_MEDIUM, $parentJobID = null, $connection = self::CONNECTION_WAIT, string $retryAfter = '', bool $overwrite = true, bool $rerunIfDataChanged = false)
    {
        $bedrock = Client::getInstance();
        try {
            $jobs = new self($bedrock);

            return $jobs->createJob($name, $data, $firstRun, $repeat, $unique, $priority, $parentJobID, $connection, $retryAfter, $overwrite, $rerunIfDataChanged);
        } catch (Exception $e) {
            $bedrock->getLogger()->alert('Could not create Bedrock job', ['exception' => $e]);

            return [];
        }
    }
}
