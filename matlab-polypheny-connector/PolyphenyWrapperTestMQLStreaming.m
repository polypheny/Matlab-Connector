classdef PolyphenyWrapperTestMQLStreaming < matlab.unittest.TestCase
    properties
        conn
        totalDocs = 1000
        batchSize = 100
        ns = "mongotest"
        coll = "unittest_collection"
    end

    methods
        % Helper to insert data
        function insertTestData(testCase, numDocs)
            queries = cell(numDocs, 1);
            for i = 1:numDocs
                queries{i} = sprintf('db.%s.insert({"test_id": %d})', testCase.coll, i);
            end
            testCase.conn.queryBatch("mongo", testCase.ns, queries);
        end
        
    end
    methods(TestClassSetup)
        function setUpNamespaceAndCollection(testCase)
            clc;
            % open connection once
            testCase.conn = polypheny.Polypheny("localhost",20590,"pa","");

            % try create collection
            try
                testCase.conn.query("sql", "", "CREATE DOCUMENT NAMESPACE IF NOT EXISTS mongotest");
                testCase.conn.query("mongo","mongotest", ...
                    'db.createCollection("unittest_collection")');
            catch
            end
        end
    end

    methods(TestClassTeardown)
        function tearDownNamespaceAndCollection(testCase)
            try
                testCase.conn.query("mongo","mongotest", 'db.unittest_collection.drop()');
                testCase.conn.query("sql", "", "DROP NAMESPACE IF EXISTS mongotest");
            catch
            end
            testCase.conn.close();
        end
    end

    methods(TestMethodSetup)
        function clearCollection(testCase)
            try
                testCase.conn.query("mongo","mongotest", ...
                    'db.unittest_collection.deleteMany({})');
            catch
            end
        end
    end

    methods(TestMethodTeardown)
        function clearCollectionAfter(testCase)
            try
                testCase.conn.query("mongo","mongotest", ...
                    'db.unittest_collection.deleteMany({})');
            catch
            end
        end
    end

    methods(Test)
        function testVerifiedInsertion(testCase)
            % Mirrors Java: testVerifiedInsertion
            countToInsert = 100;
            testCase.insertTestData(countToInsert);
            
            result = testCase.conn.query("mongo", testCase.ns, sprintf('db.%s.countDocuments({})', testCase.coll));
            % Result is JSON string, parse count
            testCase.verifyEqual(result.count, countToInsert, 'Count mismatch');
        end
        
        function testStreamingPaginationAndNoDataLoss(testCase)
            % Mirrors Java: testStreamingPaginationAndNoDataLoss
            testCase.insertTestData(testCase.totalDocs);
            
            query = sprintf('db.%s.find({})', testCase.coll);
            testCase.conn.startQuery("mongo", testCase.ns, query, testCase.batchSize);
            
            totalFetched = 0;
            while true
                batch = testCase.conn.fetchNextBatch(testCase.batchSize);
                if isempty(batch)
                    break;
                end
                
                totalFetched = totalFetched + height(batch);
                testCase.verifyLessThanOrEqual(height(batch), testCase.batchSize, 'Buffer overflow');
            end
            
            testCase.verifyEqual(totalFetched, testCase.totalDocs, 'Data loss detected');
        end
        
        function testManualBatchFetchAndReset(testCase)
            % Mirrors Java logic for testing controlled fetching
            testCase.insertTestData(10);
            query = sprintf('db.%s.find({})', testCase.coll);
            
            testCase.conn.startQuery("mongo", testCase.ns, query, 1);
            
            % Fetch 10 items one by one
            for i = 1:10
                batch = testCase.conn.fetchNextBatch(1);
                testCase.verifyFalse(isempty(batch), 'Batch should not be empty');
                testCase.verifyEqual(height(batch), 1, 'Batch size should be 1');
            end
            
            % Assert end of stream
            finalBatch = testCase.conn.fetchNextBatch(1);
            testCase.verifyTrue(isempty(finalBatch), 'Stream should be exhausted');
        end

        function testStreaming500Rows(testCase)
                % 1. Seed the database with 500 records
                seedQueries = cell(500, 1);
                for i = 1:500
                    seedQueries{i} = sprintf('db.unittest_collection.insert({"id": %d, "val": "data_%d"})', i, i);
                end
                testCase.conn.queryBatch("mongo", "mongotest", seedQueries);
                
                % 2. Define the streaming algorithm (the counter)
                testAlg = @(newBatch, state) state + height(newBatch);
                
                % 3. Run the stream (Note the corrected language -> namespace order)
                % Query: find all, BatchSize: 100
                totalRows = testCase.conn.processInBatches("mongo", "mongotest", 'db.unittest_collection.find({})', 100, testAlg, 0);
                
                % 4. Assert correctness
                testCase.verifyEqual(totalRows, 500, 'The stream did not process exactly 500 rows.');
        end
    end
end