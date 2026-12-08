<?php

declare(strict_types=1);

$server = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
if (!$server) { throw new RuntimeException($error); }
echo stream_socket_get_name($server, false), "\n";
flush();
$peer = stream_socket_accept($server, 5);
fclose($server);
if (!$peer) { exit(1); }
if ($argv[1] === 'response') {
    fgets($peer);
    fwrite($peer, "2 data\n");
    usleep(70000);
    fwrite($peer, "one\n");
    usleep(70000);
    @fwrite($peer, "two\n");
} else {
    for ($i = 0; $i < 30; ++$i) {
        if (@fwrite($peer, 'a') === false) { break; }
        usleep(20000);
    }
    @fwrite($peer, "\n");
}
fclose($peer);
