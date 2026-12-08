<?php

declare(strict_types=1);

// This runner is intentionally compatible with PHP 5.4.
chdir(dirname(__DIR__));
$phpunit = isset($argv[1]) ? $argv[1] : 'vendor/bin/phpunit';
$mode = isset($argv[2]) ? $argv[2] : 'both';
if (!is_file($phpunit) || !in_array($mode, ['tcp', 'unix', 'both'], true)) {
    fwrite(STDERR, "Usage: php tests/run-integration.php [phpunit-path] [tcp|unix|both]\n");
    exit(2);
}
$directory = sys_get_temp_dir().'/rrdcached-test-'.uniqid('', true);
if (!mkdir($directory, 0700)) { exit(2); }
$reservation = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
if (!$reservation) { throw new RuntimeException($error); }
$address = stream_socket_get_name($reservation, false);
fclose($reservation);
$socket = $directory.'/daemon.sock';
$daemon = proc_open('rrdcached -g -b '.escapeshellarg($directory).' -B -l '.escapeshellarg('unix:'.$socket)
    .' -l '.escapeshellarg($address).' -p '.escapeshellarg($directory.'/daemon.pid'),
    [0 => ['pipe', 'r'], 1 => ['file', $directory.'/daemon.log', 'a'], 2 => ['file', $directory.'/daemon.log', 'a']], $pipes);
if (!is_resource($daemon)) { throw new RuntimeException('Cannot start rrdcached'); }
fclose($pipes[0]);
register_shutdown_function(function () use ($daemon, $directory) {
    $status = proc_get_status($daemon);
    if ($status['running']) {
        // proc_open uses a shell on old PHP; use the daemon's own PID file.
        $pidFile = $directory.'/daemon.pid';
        $pid = is_file($pidFile) ? trim(file_get_contents($pidFile)) : '';
        if (preg_match('/\A[0-9]+\z/', $pid)) { exec('kill -TERM '.escapeshellarg($pid)); }
        else { proc_terminate($daemon); }
    }
    proc_close($daemon);
    $files = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($directory, FilesystemIterator::SKIP_DOTS), RecursiveIteratorIterator::CHILD_FIRST);
    foreach ($files as $file) { $file->isDir() ? rmdir($file->getPathname()) : unlink($file->getPathname()); }
    rmdir($directory);
});
$deadline = microtime(true) + 5;
do {
    $ready = @stream_socket_client('unix://'.$socket, $errno, $error, 0.05);
    if ($ready) { fclose($ready); break; }
    $state = proc_get_status($daemon);
    if (!$state['running']) { break; }
    usleep(10000);
} while (microtime(true) < $deadline);
if (!$ready) {
    fwrite(STDERR, file_get_contents($directory.'/daemon.log'));
    exit(1);
}
$modes = $mode === 'both' ? ['tcp', 'unix'] : [$mode];
foreach ($modes as $selected) {
    putenv('RRDCACHED_TEST_DIR='.$directory);
    putenv('RRDCACHED_TEST_ENDPOINT='.($selected === 'unix' ? 'unix://'.$socket : 'tcp://'.$address));
    fwrite(STDOUT, 'Testing '.$selected." endpoint\n");
    passthru(escapeshellarg(PHP_BINARY).' '.escapeshellarg($phpunit).' --testsuite Integration', $exitCode);
    if ($exitCode !== 0) { exit($exitCode); }
}
