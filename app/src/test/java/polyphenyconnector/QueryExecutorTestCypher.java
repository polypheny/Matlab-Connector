package polyphenyconnector;

import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;
import java.util.ArrayList;
import java.util.List;

public class QueryExecutorTestCypher {

    private static PolyphenyConnection myconnection;
    private static QueryExecutor myexecutor;

    private static final String NAMESPACE = "cyphertest";


    @BeforeAll
    static void setUpNamespaceAndCollection() throws Exception {
        PolyphenyConnectionTestHelper.waitForPolypheny();
        Thread.sleep( 4000 );
        myconnection = new PolyphenyConnection( "localhost", 20590, "pa", "" );
        myexecutor = new QueryExecutor( myconnection );

        try {
            myexecutor.executeSql( "CREATE GRAPH NAMESPACE IF NOT EXISTS " + NAMESPACE );
        } catch ( Exception ignoredException ) {
        }
    }


    @AfterAll
    static void tearDownNamespace() {
        try {
            myexecutor.executeCypher( NAMESPACE, "MATCH (n) DETACH DELETE n" );
            myexecutor.executeSql( "DROP NAMESPACE IF EXISTS " + NAMESPACE );
        } catch ( Exception ignored ) {
        }
        myconnection.close();
    }


    @BeforeEach
    void clearGraph() {
        try {
            myexecutor.executeCypher( NAMESPACE, "MATCH (n) DETACH DELETE n" );
        } catch ( Exception ignored ) {
        }
    }


    @AfterEach
    void clearGraphAfter() {
        try {
            myexecutor.executeCypher( NAMESPACE, "MATCH (n) DETACH DELETE n" );
        } catch ( Exception ignored ) {
        }
    }


    @Disabled
    @Test
    void testInsertSingleNode() {
        Object result = myexecutor.executeCypher( NAMESPACE,
                "CREATE (:Patient {patient_id: 'p001', age: 35})" );
        assertNotNull( result );
    }


    @Disabled
    @Test
    void testInsertMultipleNodes() {
        Object r1 = myexecutor.executeCypher( NAMESPACE, "CREATE (:Patient {patient_id: 'p001', age: 35})" );
        Object r2 = myexecutor.executeCypher( NAMESPACE, "CREATE (:Patient {patient_id: 'p002', age: 52})" );
        Object r3 = myexecutor.executeCypher( NAMESPACE, "CREATE (:Patient {patient_id: 'p003', age: 28})" );
        assertNotNull( r1 );
        assertNotNull( r2 );
        assertNotNull( r3 );
    }


    @Disabled
    @Test
    void testInsertRelationship() {
        myexecutor.executeCypher( NAMESPACE, "CREATE (:Patient {patient_id: 'p001', age: 35})" );
        myexecutor.executeCypher( NAMESPACE, "CREATE (:Patient {patient_id: 'p002', age: 52})" );
        Object result = myexecutor.executeCypher( NAMESPACE,
                "MATCH (a:Patient {patient_id: 'p001'}), (b:Patient {patient_id: 'p002'}) " +
                        "CREATE (a)-[:INFECTED_BY]->(b)" );
        assertNotNull( result );
    }


    @Disabled
    @Test
    void testSyntaxErrorThrows() {
        assertThrows( RuntimeException.class, () -> myexecutor.executeCypher( NAMESPACE, "THIS IS NOT CYPHER" )
        );
    }


    @Disabled
    @Test
    void testBatchInsert() {
        List<String> queries = new ArrayList<>();
        for ( int i = 0; i < 10; i++ ) {
            queries.add( "CREATE (:Patient {patient_id: 'p" + i + "', age: " + (20 + i) + "})" );
        }
        List<List<String>> results = myexecutor.executeBatchCypher( NAMESPACE, queries );
        assertEquals( 10, results.size() );
    }

}