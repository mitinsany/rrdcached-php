#!/bin/sh
set -eu

if [ "${LOWEST:-no}" = yes ]; then
    # Historical PHPUnit releases declared PHP ranges wider than they could run.
    # Resolve the lowest supported toolset for this runtime, not PHPUnit 4 on 8.x.
    case "${PHP_SERIES:?PHP_SERIES is required for lowest-dependency checks}" in
        5.4|5.5) phpunit='^4.8.36' ;;
        5.6) phpunit='^5.7.27' ;;
        7.0) phpunit='^6.5.14' ;;
        7.1) phpunit='^7.5.20' ;;
        7.2|7.3|7.4) phpunit='^8.5.48' ;;
        8.0|8.1|8.2) phpunit='^9.6' ;;
        8.3|8.4) phpunit='^12.0' ;;
        8.5|8.6) phpunit='^13.0' ;;
        *) echo 'Unsupported PHP series for development tools' >&2; exit 2 ;;
    esac
    composer update --no-interaction --prefer-dist --prefer-lowest --prefer-stable --with "phpunit/phpunit:$phpunit"
else
    composer update --no-interaction --prefer-dist
fi
