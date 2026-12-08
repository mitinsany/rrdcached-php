<?php

declare(strict_types=1);

namespace RrdCached\Exception;

use RrdCached\Command;
use RrdCached\Response;

class ServerException extends \RrdCached\RrdCachedException
{
    private Command $command;
    private Response $response;

    public function __construct(Command $command, Response $response)
    {
        parent::__construct($command->getName().': '.$response->getMessage(), $response->getCode());
        $this->command = $command;
        $this->response = $response;
    }

    public function getCommand(): Command { return $this->command; }
    public function getResponse(): Response { return $this->response; }
}
