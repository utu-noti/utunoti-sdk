<?php

declare(strict_types=1);

namespace UtuNoti;

final class ApiError extends \RuntimeException
{
    public function __construct(
        public readonly string $errorCode,
        public readonly ?int $status = null,
        public readonly ?float $retryAt = null,
        public readonly ?string $registrationUrl = null,
    ) {
        parent::__construct($errorCode);
    }
}
