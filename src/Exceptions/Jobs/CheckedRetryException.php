<?php

namespace Expensify\Bedrock\Exceptions\Jobs;

use Expensify\Bedrock\Exceptions\BedrockError;

class CheckedRetryException extends BedrockError
{
    /**
     * @param list<array{object: string, key: string, expectedSHA256: ?string, value?: mixed, moveFrom?: array{object: string, key: string, expectedSHA256: string}}> $changes
     */
    public function __construct(private array $changes, private int $delay = 0, private ?string $parkIfUnchanged = null)
    {
        parent::__construct('Retry with checked job data changes');
    }

    /**
     * @return list<array{object: string, key: string, expectedSHA256: ?string, value?: mixed, moveFrom?: array{object: string, key: string, expectedSHA256: string}}>
     */
    public function getChanges(): array
    {
        return $this->changes;
    }

    public function getDelay(): int
    {
        return $this->delay;
    }

    public function getParkIfUnchanged(): ?string
    {
        return $this->parkIfUnchanged;
    }
}
