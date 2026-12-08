<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Batch;
use RrdCached\Client;
use RrdCached\Command;

class DaemonTest extends TestCase
{
    private function client()
    {
        $endpoint = getenv('RRDCACHED_TEST_ENDPOINT');
        if (!$endpoint) { $this->markTestSkipped('Use tests/run-integration.php to start an isolated daemon'); }
        $client = Client::fromEndpoint($endpoint, 2.0);
        $client->connect();
        return $client;
    }

    private function options()
    {
        return ['-b', '1699999800', '-s', '60', 'DS:value:GAUGE:600:U:U', 'RRA:AVERAGE:0.5:1:60'];
    }

    public function testCreateUpdateFetchAndMetadata()
    {
        $client = $this->client();
        $file = 'roundtrip-'.uniqid().'.rrd';
        $this->assertTrue($client->create($file, $this->options())->isSuccess());
        $this->assertTrue($client->update($file, ['1699999860:12', '1699999920:24'])->isSuccess());
        $this->assertTrue($client->pending($file)->isSuccess());
        $client->flush($file);
        $this->assertTrue(count($client->info($file)->getLines()) > 0);
        $this->assertTrue($client->first($file)->isSuccess());
        $this->assertTrue(strpos($client->last($file)->getMessage(), '1699999920') !== false);
        $fetch = $client->fetch($file, 'AVERAGE', 1699999800, 1700000040);
        $this->assertTrue(count($fetch->getLines()) > 0);
        $this->assertTrue(strpos(implode("\n", $fetch->getLines()), 'value') !== false);
        $binary = $client->fetchBin($file, 'AVERAGE', 1699999800, 1700000040);
        $data = $binary->getDataSets();
        $this->assertTrue(isset($data['value']));
        $this->assertTrue(count($data['value']) > 0);
        $this->assertTrue(count(array_filter($data['value'], 'is_finite')) > 0);
        // A subsequent text response must not consume leftover binary bytes.
        $this->assertTrue(count($client->stats()->getLines()) > 0);
        $client->queue();
        $client->help('UPDATE');
        $client->flushAll();
        $client->quit();
        $this->assertFalse($client->isConnected());

        if (!getenv('RRDCACHED_TEST_EXTERNAL_RRDTOOL')) {
            $path = getenv('RRDCACHED_TEST_DIR').'/'.$file;
            $output = [];
            exec('rrdtool last '.escapeshellarg($path).' 2>&1', $output, $status);
            $this->assertSame(0, $status, implode("\n", $output));
            $this->assertSame('1699999920', trim(implode("\n", $output)));
        }
    }

    public function testEscapingAndNonOverwritingCreation()
    {
        $client = $this->client();
        $file = 'space and \\ slash-'.uniqid().'.rrd';
        $client->createAndUpdate($file, $this->options(), ['1699999860:12']);
        $client->flush($file);
        $this->assertTrue(is_file(getenv('RRDCACHED_TEST_DIR').'/'.$file));
        $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client, $file) {
            $client->create($file, ['-b', '1699999800', '-s', '60', 'DS:other:COUNTER:600:U:U', 'RRA:AVERAGE:0.5:1:60']);
        });
        $this->assertTrue(strpos(implode("\n", $client->info($file)->getLines()), 'ds[value]') !== false);
        $client->close();
    }

    public function testBatchesWithSuccessFailureAndFollowingCommands()
    {
        $client = $this->client();
        $file = 'batch-'.uniqid().'.rrd';
        $batch = new Batch();
        $batch->add(Command::create($file, $this->options()));
        $batch->add(Command::update($file, ['1699999860:42']));
        $batch->add(Command::update('missing-'.uniqid().'.rrd', ['1699999860:1']));
        $result = $client->executeBatch($batch);
        $this->assertFalse($result->isSuccess());
        $this->assertSame([3], array_keys($result->getErrors()));
        $this->assertTrue($client->stats()->isSuccess());
        $success = new Batch();
        $success->add(new Command('FLUSH', [$file]));
        $this->assertTrue($client->executeBatch($success)->isSuccess());
        $this->assertTrue($client->last($file)->isSuccess());
        $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client) { $client->info('does-not-exist.rrd'); });
        $this->assertTrue($client->stats()->isSuccess());
        $client->forget($file);
        $client->close();
    }

    public function testRawBatchCreateCannotOverwriteExistingRrd()
    {
        $client = $this->client();
        $file = 'protected-'.uniqid().'.rrd';
        $client->createAndUpdate($file, $this->options(), ['1699999860:42']);
        $client->flush($file);
        $options = ['-b', '1699999800', '-s', '60', 'DS:replacement:GAUGE:600:U:U', 'RRA:AVERAGE:0.5:1:60'];
        $batch = new Batch();
        $batch->add(new Command('CREATE', array_merge([$file], $options)));
        $result = $client->executeBatch($batch);
        $this->assertFalse($result->isSuccess());
        $this->assertTrue(strpos(implode("\n", $client->info($file)->getLines()), 'ds[value]') !== false);
        $client->close();
    }


    public function testNamedCreateOperandCannotOverwriteExistingRrd()
    {
        $client = $this->client();
        $file = 'operand-'.uniqid().'.rrd';
        $client->createAndUpdate($file, $this->options(), ['1699999860:42']);
        $client->flush($file);
        $directory = getenv('RRDCACHED_TEST_DIR');
        $this->assertTrue(copy($directory.'/'.$file, $directory.'/-O'));
        $options = ['-r', '-O', '-b', '1699999800', '-s', '60',
            'DS:replacement:GAUGE:600:U:U', 'RRA:AVERAGE:0.5:1:60'];
        $e = $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client, $file, $options) {
            $client->create($file, $options);
        });
        $this->assertTrue(stripos($e->getMessage(), 'exists') !== false);
        $this->assertTrue(strpos(implode("\n", $client->info($file)->getLines()), 'ds[value]') !== false);
        $client->close();
    }


    public function testRecursiveCreateRejectionInvalidatesAmbiguousConnection()
    {
        $client = $this->client();
        $file = 'missing-parent-'.uniqid().'/metrics.rrd';
        $options = $this->options();
        $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client, $file, $options) {
            $client->create($file, $options);
        });
        $this->assertFalse($client->isConnected());
        $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($client) { $client->stats(); });
        $client->connect();
        $this->assertTrue($client->stats()->isSuccess());
        $client->close();
    }


    public function testRecursiveCreateBatchKeepsAllFailureIndexes()
    {
        $client = $this->client();
        $batch = new Batch();
        $batch->add(Command::create('missing-parent-'.uniqid().'/metrics.rrd', $this->options()));
        $batch->add(Command::update('missing-'.uniqid().'.rrd', ['1699999860:1']));
        $result = $client->executeBatch($batch);
        $errors = $result->getErrors();
        $this->assertSame([1, 2], array_keys($errors));
        $this->assertTrue(strpos($errors[1]['message'], 'Did you pass -R') !== false);
        $this->assertTrue($client->stats()->isSuccess());
        $client->close();
    }

}
