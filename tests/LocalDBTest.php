<?php

declare(strict_types=1);

namespace Expensify\Bedrock\Tests;

use Expensify\Bedrock\LocalDB;
use Expensify\Bedrock\Stats\NullStats;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class LocalDBTest extends TestCase
{
    private string $path;

    private LocalDB $localDB;

    protected function setUp(): void
    {
        $this->path = tempnam(sys_get_temp_dir(), 'localDBTest');
        $this->localDB = new LocalDB($this->path, new NullLogger(), new NullStats());
        $this->localDB->open();
        $this->localDB->write('CREATE TABLE localJobs (localJobID integer PRIMARY KEY, jobName text NOT NULL);');
    }

    protected function tearDown(): void
    {
        $this->localDB->close();
        unlink($this->path);
    }

    public function testReadAllReturnsEveryRow(): void
    {
        // Given a table with three rows
        $this->localDB->write("INSERT INTO localJobs (localJobID, jobName) VALUES (1, 'a'), (2, 'b'), (3, 'c');");

        // When every row is read
        $rows = $this->localDB->readAll('SELECT localJobID, jobName FROM localJobs ORDER BY localJobID;');

        // Then each row comes back as a numerically indexed array
        $this->assertSame([[1, 'a'], [2, 'b'], [3, 'c']], $rows);
    }

    public function testReadAllReturnsAnEmptyArrayWhenNoRowMatches(): void
    {
        // Given an empty table
        // When every row is read
        $rows = $this->localDB->readAll('SELECT localJobID, jobName FROM localJobs;');

        // Then no rows come back
        $this->assertSame([], $rows);
    }

    public function testReadReturnsOnlyTheFirstRow(): void
    {
        // Given a table with two rows
        $this->localDB->write("INSERT INTO localJobs (localJobID, jobName) VALUES (1, 'a'), (2, 'b');");

        // When the rows are read with read()
        $row = $this->localDB->read('SELECT localJobID, jobName FROM localJobs ORDER BY localJobID;');

        // Then only the first row comes back
        $this->assertSame([1, 'a'], $row);
    }
}
