<?php

declare(strict_types=1);

namespace RrdCached\Exception;

use RrdCached\Command;
use RrdCached\Response;

class ServerException extends \RrdCached\RrdCachedException
{
    public function __construct(private readonly Command $command, private readonly Response $response)
    {
        parent::__construct($command->getName().': '.$response->getMessage(), $response->getCode());
    }

    public function getCommand(): Command { return $this->command; }
    public function getResponse(): Response { return $this->response; }
}
