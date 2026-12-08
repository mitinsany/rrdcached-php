<?php

namespace RrdCached\Exception;

use RrdCached\Command;
use RrdCached\Response;

class ServerException extends \RrdCached\RrdCachedException
{
    private $command;
    private $response;

    public function __construct(Command $command, Response $response)
    {
        parent::__construct($command->getName().': '.$response->getMessage(), $response->getCode());
        $this->command = $command;
        $this->response = $response;
    }

    public function getCommand() { return $this->command; }
    public function getResponse() { return $this->response; }
}
