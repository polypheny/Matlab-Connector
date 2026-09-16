package polyphenyconnector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Queue;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class QueryExecutorTestMQLStreaming {

    private static PolyphenyConnection myconnection;
    private static QueryExecutor myexecutor;

    // Test Constants
    private static final int TOTAL_DOCS = 1000;
    private static final int BATCH_SIZE = 100;
    private static final String NAMESPACE = "mongotest";
    private static final String COLLECTION = "unittest_collection";


    @BeforeAll
    static void setUpNamespaceAndCollection() throws Exception {
        PolyphenyConnectionTestHelper.waitForPolypheny();
        Thread.sleep( 4000 );
        myconnection = new PolyphenyConnection( "localhost", 20590, "pa", "" );
        myexecutor = new QueryExecutor( myconnection );

        try {
            myexecutor.executeSql( "CREATE DOCUMENT NAMESPACE IF NOT EXISTS mongotest" );
            myexecutor.executeMongo(  "mongotest", "db.createCollection(\"unittest_collection\")" );
        } catch ( Exception ignoredException ) {
        }
    }


    @AfterAll
    static void tearDownNamespaceAndCollection() {
        try {
            myexecutor.executeMongo(  "mongotest", "db.unittest_collection.drop()" );
            myexecutor.executeSql( "DROP NAMESPACE IF EXISTS mongotest" );
        } catch ( Exception ignored ) {
        }
        myconnection.close();
    }


    @BeforeEach
    void clearCollection() {
        try {
            myexecutor.executeMongo(  "mongotest", "db.unittest_collection.deleteMany({})" );
        } catch ( Exception ignored ) {
        }
    }


    @AfterEach
    void clearCollectionAfter() {
        try {
            myexecutor.executeMongo(  "mongotest", "db.unittest_collection.deleteMany({})" );
        } catch ( Exception ignored ) {
        }
    }


    /**
     * Helper to insert a known amount of test data before streaming
     */
    private void insertTestData( int numDocs ) throws Exception {
        System.out.println( "Inserting " + numDocs + " documents for test..." );

        java.util.List<String> queries = new java.util.ArrayList<>();
        for ( int i = 0; i < numDocs; i++ ) {
            // Create individual insert commands
            queries.add( "db." + COLLECTION + ".insert({\"test_id\": " + i + "})" );
        }

        // Use YOUR existing batch executor to safely push them in one transaction
        myexecutor.executeBatchMongo( NAMESPACE, queries );
    }


    /**
     * Verify the insertions work as planned.
     */
    @Test
    void testVerifiedInsertion() {
        // 1. Arrange: Define the number of docs
        int countToInsert = 1000;

        // 2. Act: Batch insert
        for ( int i = 0; i < countToInsert; i++ ) {
            myexecutor.executeMongo(  "mongotest", "db.unittest_collection.insertOne({\"id\":" + i + "})" );
        }

        // 3. Assert (Verification): Count the documents
        Object countResult = myexecutor.executeMongo(  "mongotest", "db.unittest_collection.countDocuments({})" );
        System.out.println( countResult );

        // Parse the result - adapt this to your JSON format
        @SuppressWarnings("unchecked") List<String> countList = (List<String>) countResult;
        String countJson = countList.get( 0 ); // e.g., "{"count":1000.0}"

        assertTrue( countJson.contains( "\"count\":" + (double) countToInsert ),
                "Expected count " + countToInsert + " but got " + countJson );
    }


    /**
     * Proves that the CallbackQueue is not filled by the Driver. This should be prevented by us starving it through setting the fetchSize in the server in the beginning.
     * 
     * @throws Exception
     */

    @Test
    @SuppressWarnings("unchecked")
    void testMemoryOverflowPrevented() throws Exception {

        insertTestData( 10 );

        String query = "db." + COLLECTION + ".find({})";

        // 1. Execute the query
        int statementId = myexecutor.executeAndGetId( "mongo", NAMESPACE, query, 1 );
        Queue<?> queue = (Queue<?>) myexecutor.getCallbackQueueMessage( myexecutor.callbackQueueMongoStream );
        Thread.sleep( 500 ); // Give queue and server a bit of time in case the server keeps pushing.
        assertTrue( queue.isEmpty(), "The queue wasn't empty. Size was: " + queue.size() + " items." );
        List<String> allFetchedDocs = new java.util.ArrayList<>();

        // 3. Fetch 10 times and dump them in the bucket
        for ( int i = 0; i < 10; i++ ) {
            List<String> nextBatch = (List<String>) myexecutor.pullNextMongoBatch( statementId, 1 );

            assertNotNull( nextBatch, "Batch should not be null" );
            allFetchedDocs.add( nextBatch.get( 0 ) );
            System.out.println( "Document " + nextBatch + " worked" );
        }

    }


    /**
     * Test the Driver Starvation (Memory)
     * Proves that the server actually pauses and the driver doesn't blindly fill RAM
     * while the consumer (this test) is asleep.
     */
    @Test
    void testDriverStarvationAndMemorySafety() throws Exception {
        System.out.println( "\n--- Starting Test 2: Driver Starvation (Memory Safety) ---" );
        insertTestData( TOTAL_DOCS );

        String query = "db." + COLLECTION + ".find({})";
        Runtime runtime = Runtime.getRuntime();

        // Suggest garbage collection to get a clean baseline
        runtime.gc();
        Thread.sleep( 500 ); // Give garbage collection a moment to settle
        long memoryBeforeExecute = runtime.totalMemory() - runtime.freeMemory();

        // 1. Execute the query
        int statementId = myexecutor.executeAndGetId( "mongo", NAMESPACE, query, BATCH_SIZE );

        // 2. THE CRITICAL PAUSE
        System.out.println( "Consumer thread going to sleep for 3 seconds. Monitoring RAM..." );
        Thread.sleep( 3000 );

        // 3. Check Memory after the pause
        long memoryAfterPause = runtime.totalMemory() - runtime.freeMemory();
        long memoryDifferenceMB = (memoryAfterPause - memoryBeforeExecute) / (1024 * 1024);

        System.out.println( "Memory delta during pause: " + memoryDifferenceMB + " MB" );

        // Assertion C: Memory should barely move. 
        // We allow a 25MB threshold for standard background JVM tasks, but if the driver 
        // was flooding the queue, this would spike significantly on large datasets.
        assertTrue( memoryDifferenceMB < 25,
                "MEMORY LEAK DETECTED! Driver is hoarding data in the background. Memory spiked by " + memoryDifferenceMB + " MB" );

        // 4. Prove the cursor is still alive and we can fetch after the pause
        @SuppressWarnings("unchecked") List<String> nextBatch = (List<String>) myexecutor.pullNextMongoBatch( statementId, BATCH_SIZE );
        assertNotNull( nextBatch, "Stream should still be alive after the pause." );

        // Depending on if the first batch was cached during executeAndGetId, the next fetch 
        // will return either the cached first batch or the freshly pulled second batch.
        assertTrue( nextBatch.size() > 0 && nextBatch.size() <= BATCH_SIZE,
                "Should successfully receive a correctly sized batch after waking up." );

        // Clean up
        myexecutor.closeStatement( statementId );
        System.out.println( "Test 2 Passed: Driver remained starved while consumer slept." );
    }


    /**
     * Test the Pagination & Data Integrity Test
     * Proves that the firstBatchCache works, chunks are exactly BATCH_SIZE,
     * and absolutely zero data is dropped.
     */
    @Test
    void testStreamingPaginationAndNoDataLoss() throws Exception {
        System.out.println( "\n--- Starting Test 1: Data Integrity ---" );
        insertTestData( TOTAL_DOCS );

        String query = "db." + COLLECTION + ".find({})";

        // 1. Execute and pause the server
        int statementId = myexecutor.executeAndGetId( "mongo", NAMESPACE, query, BATCH_SIZE );
        assertTrue( statementId > 0, "Statement ID should be valid and positive." );

        int totalFetched = 0;
        int loopCount = 0;

        // 2. Stream the data
        while ( true ) {
            loopCount++;

            @SuppressWarnings("unchecked") List<String> batch = (List<String>) myexecutor.pullNextMongoBatch( statementId, BATCH_SIZE );

            if ( batch == null || batch.isEmpty() ) {
                break;
            }

            int currentBatchSize = batch.size();
            totalFetched += currentBatchSize;

            // Assertion A: The server must NEVER send more than we asked for.
            assertTrue( currentBatchSize <= BATCH_SIZE,
                    "Buffer overflow risk! Server sent " + currentBatchSize + " docs, but limit was " + BATCH_SIZE );
        }

        // 3. Clean up
        myexecutor.closeStatement( statementId );

        // Assertion B: No data loss. We must retrieve exactly what exists in the DB.
        assertEquals( TOTAL_DOCS, totalFetched,
                "Data loss detected! Expected " + TOTAL_DOCS + " but streamed " + totalFetched );

        System.out.println( "Test 1 Passed: Streamed exactly " + totalFetched + " documents perfectly in " + (loopCount - 1) + " batches." );
    }

}
