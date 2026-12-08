<?php

// Deliberately no strict_types: native PHP scalar coercion is caller-controlled.
function rrdWeakTransport($timeout)
{
    return new \RrdCached\StreamTransport('tcp://localhost:42217', $timeout);
}
