package polyphenyconnector;

import java.util.*;
import org.junit.jupiter.api.*;
import org.polypheny.jdbc.PolyphenyResultSet;

import org.polypheny.jdbc.types.TypedValue;

import java.lang.reflect.Field;
import org.polypheny.jdbc.Scrollable;
import org.polypheny.jdbc.ForwardOnlyScroller;

public class QueryExecutorTestSQLStreaming {

    private static PolyphenyConnection myconnection;
    private static QueryExecutor myexecutor;

    private static final Field RESULT_SCROLLER;
    private static final Field SCOLLER_VALUES;
    // LOCKPICKING This runs ONCE to find the coordinate of the PROTO_FIELD and reflect the function.
    static {
        try {
            // LOCKPICKING for PROTO_FIELD in TypedValue 
            RESULT_SCROLLER = PolyphenyResultSet.class.getDeclaredField( "resultScroller" );
            RESULT_SCROLLER.setAccessible( true );

            SCOLLER_VALUES = ForwardOnlyScroller.class.getDeclaredField( "values" );
            SCOLLER_VALUES.setAccessible( true );
        } catch ( Exception e ) {
            throw new RuntimeException( "Lockpick failed. Check driver version.", e );
        }
    }


    /**
     * Lockpicking the PolyphenyResultSet class so we can look at what data is actually inside it (the Scrollable<List<TypedValue>> object). We need to do this to assert that the Memory is not overflown by a greedy ResultSet that keeps pulling data from the server.
     * 
     * @param prs The PolyphenyResultSet object that we want to inspect. It is expected to be a ForwardOnlyScroller.
     * @return The Scrollable<List<TypedValue>> object that contains the data.
     */
    @SuppressWarnings("unchecked")
    protected Scrollable<List<TypedValue>> getResultScroller( PolyphenyResultSet prs ) {
        try {
            return (Scrollable<List<TypedValue>>) RESULT_SCROLLER.get( prs );
        } catch ( Exception e ) {
            return null;
        }
    }


    protected LinkedList<List<TypedValue>> getForwadOnlyScrollerValues( ForwardOnlyScroller fwos ) {
        try {
            return (LinkedList<List<TypedValue>>) SCOLLER_VALUES.get( fwos );
        } catch ( Exception e ) {
            return null;
        }
    }


    /**
     * Helper function that gets the ScrollerSize through reflection
     * 
     * @param scroller This is the Scrollable object that we want to inspect. It is expected to be a ForwardOnlyScroller.
     * @return The size of the internal LinkedList buffer of the scroller. If the scroller is null or the internal list is null, it returns 0.
     * @throws Exception
     */
    private int getScrollerSizeSafely( Scrollable<?> scroller ) throws Exception {
        // We know from decompilation that the class is ForwardOnlyScroller 
        // and the field is 'values'.
        Field f = scroller.getClass().getDeclaredField( "values" );
        f.setAccessible( true );

        // Cast it to LinkedList so we can use size() directly
        LinkedList<?> values = (LinkedList<?>) f.get( scroller );
        return (values != null) ? values.size() : 0;
    }


    /**
     * @Description Helper function to bulk insert dummy data for streaming tests.
     * 
     * @param rowCount The number of rows to insert into the unittest_table. Each row will have a unique ID and a dummy name.
     */
    private void insertDummyData( int rowCount ) {
        if ( rowCount <= 0 )
            return;
        for ( int i = 1; i <= rowCount; i++ ) {
            myexecutor.executeSql( " INSERT INTO unittest_namespace.unittest_table (id,name) VALUES (" + i + ", 'Dummy')" );
        }
    }


    @BeforeAll
    static void setUpNamespaceAndTable() throws Exception {

        // Wait for Polypheny to be available and connect to localhost. We do this because we run all the JUnit tests on our local machine. 
        PolyphenyConnectionTestHelper.waitForPolypheny();
        Thread.sleep( 4000 );
        myconnection = new PolyphenyConnection( "localhost", 20590, "pa", "" );
        myexecutor = new QueryExecutor( myconnection );

        // 1. Setup tables for .execute()
        // Delete any TABLE called <unittest_table> and any NAMESPACE <unittest_namespace> if it exists. This is important so we can insert it
        // cleanly, in case tests break mid run the cleanup "@Afterall" might not have been executed properly.
        try {
            myexecutor.executeSql( "DROP TABLE IF EXISTS unittest_namespace.unittest_table" );
            myexecutor.executeSql( "DROP NAMESPACE IF EXISTS unittest_namespace" );
            myexecutor.executeSql( "DROP NAMESPACE IF EXISTS shop" );
        } catch ( Exception ignored ) {
        }

        // Creates the NAMESPACE <unittest_namespace> and TABLE <unittest_table>.

        myexecutor.executeSql( "CREATE DOCUMENT NAMESPACE IF NOT EXISTS shop" );
        myexecutor.executeSql( "CREATE SCHEMA unittest_namespace" );
        myexecutor.executeSql( "CREATE TABLE unittest_namespace.unittest_table (id INT NOT NULL, name VARCHAR(100), PRIMARY KEY(id))" );

        // 2. Setup tables for executeBatch()
        // Delete any tables that might still exist as described before.
        try {
            myexecutor.executeSql( "DROP TABLE IF EXISTS unittest_namespace.batch_table" );
        } catch ( Exception ignored ) {
        }
        myexecutor.executeSql( "CREATE TABLE unittest_namespace.batch_table (" + "emp_id INT NOT NULL, " + "name VARCHAR(100), " + "gender VARCHAR(10), " + "birthday DATE, " + "employee_id INT, " + "PRIMARY KEY(emp_id))" );

    }


    @AfterAll
    static void tearDownNamespaceAndTable() {
        // Cleans up the TABLE and NAMESPACE we created so we leave no trace after the tests.
        myexecutor.executeSql( "DROP TABLE IF EXISTS unittest_namespace.unittest_table" );
        myexecutor.executeSql( "DROP TABLE IF EXISTS unittest_namespace.batch_table" );
        myexecutor.executeSql( "DROP NAMESPACE IF EXISTS unittest_namespace" );
        myexecutor.executeSql( "DROP NAMESPACE IF EXISTS shop" );
        myconnection.close();
    }


    @BeforeEach
    void clearTable() {
        myexecutor.executeSql( "DELETE FROM unittest_namespace.unittest_table" );
        myexecutor.executeSql( "DELETE FROM unittest_namespace.batch_table" );
    }


    @AfterEach
    void clearTableAfter() {
        myexecutor.executeSql( "DELETE FROM unittest_namespace.unittest_table" );
        myexecutor.executeSql( "DELETE FROM unittest_namespace.batch_table" );
    }


    /**
     * This tests, that the driver always automatically prefetches 100 rows and drains them to 0 before fetching a new 100 rows.
     * 
     * @throws Exception
     */
    @Test
    void testMemorySafety() throws Exception {
        int totalRows = 1000;
        // 1. Bulk insert exactly 10 rows
        insertDummyData( totalRows );

        // 2. Set batch size (fetchSize) to 1 and start the stream
        String query = "SELECT id, name FROM unittest_namespace.unittest_table";
        boolean isResultSet = myexecutor.executeAndGetSqlResultSet( query, 1 );
        Assertions.assertTrue( isResultSet, "Execute should return a ResultSet" );

        PolyphenyResultSet prs = myexecutor.polyphenyResultSet;
        Assertions.assertNotNull( prs, "The internal PolyphenyResultSet stream should not be null" );

        for ( int i = 1; i <= totalRows; i++ ) {
            // Pull the next batch of size 1
            Object batchObj = myexecutor.pullNextSqlBatch( 1 );
            Assertions.assertNotNull( batchObj, "Batch result should not be null on iteration " + i );

            // Unpack the Object[] payload
            // Payload structure: Object[]{ colNames, instantiatedColumnTypes, resultColumns }
            Object[] payload = (Object[]) batchObj;
            Object[] resultColumns = (Object[]) payload[2]; // resultColumns
            // Extract the 'id' column. Your mapping logic safely forces INTEGER into double[]
            double[] idColumn = (double[]) resultColumns[0];

            // ASSERTION 1: The ID is correct and batch contains exactly 1 row
            Assertions.assertEquals( 1, idColumn.length, "Batch should contain exactly 1 row." );
            Assertions.assertEquals( (double) i, idColumn[0], "The ID fetched should match the loop iteration." );
            // ASSERTION 2: The internal scroller buffer stays at exactly 1
            Scrollable<List<TypedValue>> scroller = getResultScroller( prs );
            Assertions.assertNotNull( scroller, "Scroller should not be null." );
            int scrollerSize = getScrollerSizeSafely( scroller );
            Assertions.assertEquals( Math.max( 100 - i, 0 ), scrollerSize, "Memory Overflow: Scroller buffer size exceeds 1 on iteration " + i );

        }

    }


    @Test
    void testPullNextBatchSizeAndOrder() throws Exception {
        int batchSize = 120;
        int totalRows = 240; // Two full batches
        insertDummyData( totalRows );

        myexecutor.executeAndGetSqlResultSet( "SELECT id FROM unittest_namespace.unittest_table", 1 );

        // Test Batch 1 (Rows 1-120)
        Object batch1 = myexecutor.pullNextSqlBatch( batchSize );
        Object[] payload1 = (Object[]) batch1;
        double[] ids1 = (double[]) ((Object[]) payload1[2])[0];

        Assertions.assertEquals( batchSize, ids1.length, "Batch 1 wrong size" );
        Assertions.assertEquals( 1.0, ids1[0], "Batch 1 start ID wrong" );
        Assertions.assertEquals( 120.0, ids1[119], "Batch 1 end ID wrong" );

        // Test Batch 2 (Rows 121-240)
        Object batch2 = myexecutor.pullNextSqlBatch( batchSize );
        Object[] payload2 = (Object[]) batch2;
        double[] ids2 = (double[]) ((Object[]) payload2[2])[0];

        Assertions.assertEquals( batchSize, ids2.length, "Batch 2 wrong size" );
        Assertions.assertEquals( 121.0, ids2[0], "Batch 2 start ID wrong" );
        Assertions.assertEquals( 240.0, ids2[119], "Batch 2 end ID wrong" );

        System.out.println( "Batch fetching verified: Sequential data integrity confirmed." );
    }

}
