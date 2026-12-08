<?php

declare(strict_types=1);

spl_autoload_register(function ($class) {
    $prefix = 'RrdCached\\';
    if (strpos($class, $prefix) === 0) {
        $file = dirname(__DIR__).'/src/'.str_replace('\\', '/', substr($class, strlen($prefix))).'.php';
        if (is_file($file)) {
            require $file;
        }
    }
});

if (!class_exists('PHPUnit\\Framework\\TestCase')) {
    class_alias('PHPUnit_Framework_TestCase', 'PHPUnit\\Framework\\TestCase');
}

require __DIR__.'/Support/TestCase.php';
