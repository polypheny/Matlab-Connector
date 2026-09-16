classdef PolyphenyWrapperTestSQLStreaming < matlab.unittest.TestCase
    properties
        conn
        ns = "streamtest"
    end

    methods(TestClassSetup)
        function setUp(testCase)
            clc;
            testCase.conn = polypheny.Polypheny("localhost",20590,"pa","");
            try
                testCase.conn.query("sql","","DROP TABLE IF EXISTS streamtest.stream_table");
                testCase.conn.query("sql","","DROP NAMESPACE IF EXISTS streamtest");
            catch
            end
            testCase.conn.query("sql","","CREATE SCHEMA streamtest");
            testCase.conn.query("sql","","CREATE TABLE streamtest.stream_table (id INT NOT NULL, val VARCHAR(100), PRIMARY KEY(id))");
        end
    end

    methods(TestClassTeardown)
        function tearDown(testCase)
            try
                testCase.conn.query("sql","","DROP TABLE IF EXISTS streamtest.stream_table");
                testCase.conn.query("sql","","DROP NAMESPACE IF EXISTS streamtest");
            catch
            end
            testCase.conn.close();
        end
    end

    methods(TestMethodSetup)
        function clearTable(testCase)
            try
                testCase.conn.query("sql","","DELETE FROM streamtest.stream_table");
            catch
            end
        end
    end

    methods(TestMethodTeardown)
        function clearTableAfter(testCase)
            try
                testCase.conn.query("sql","","DELETE FROM streamtest.stream_table");
            catch
            end
        end
    end

    methods(Test)
        function testStreamingPaginationAndNoDataLoss(testCase)
            N = 1000;
            batchSize = 100;
            queries = cell(N,1);
            for j = 1:N
                queries{j} = sprintf("INSERT INTO streamtest.stream_table VALUES (%d, 'data_%d')", j, j);
            end
            testCase.conn.queryBatch("sql","",queries);

            testCase.conn.startQuery("sql","","SELECT * FROM streamtest.stream_table", batchSize);
            totalFetched = 0;
            while true
                batch = testCase.conn.fetchNextBatch(batchSize);
                if isempty(batch)
                    break;
                end
                testCase.verifyLessThanOrEqual(height(batch), batchSize, 'Batch exceeds batchSize');
                totalFetched = totalFetched + height(batch);
            end
            testCase.verifyEqual(totalFetched, N, 'Data loss detected');
        end

        function testManualBatchFetchAndReset(testCase)
            for j = 1:10
                testCase.conn.query("sql","",sprintf("INSERT INTO streamtest.stream_table VALUES (%d, 'val_%d')", j, j));
            end

            testCase.conn.startQuery("sql","","SELECT * FROM streamtest.stream_table", 1);
            for i = 1:10
                batch = testCase.conn.fetchNextBatch(1);
                testCase.verifyFalse(isempty(batch), 'Batch should not be empty');
                testCase.verifyEqual(height(batch), 1, 'Batch size should be 1');
            end

            finalBatch = testCase.conn.fetchNextBatch(1);
            testCase.verifyTrue(isempty(finalBatch), 'Stream should be exhausted');
        end

        function testProcessInBatches500Rows(testCase)
            queries = cell(500,1);
            for j = 1:500
                queries{j} = sprintf("INSERT INTO streamtest.stream_table VALUES (%d, 'data_%d')", j, j);
            end
            testCase.conn.queryBatch("sql","",queries);

            testAlg = @(batch, state) state + height(batch);
            totalRows = testCase.conn.processInBatches("sql","","SELECT * FROM streamtest.stream_table", 100, testAlg, 0);
            testCase.verifyEqual(totalRows, 500, 'Stream did not process exactly 500 rows');
        end
    end
end