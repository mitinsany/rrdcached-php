.PHONY: tests integration

tests:
	composer test

integration:
	php tests/run-integration.php
