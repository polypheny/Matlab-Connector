
clc; clear all; close all;
conn = polypheny.Polypheny("localhost", 20590, "pa", "");

% Setup
try conn.query("sql", "", "DROP NAMESPACE IF EXISTS crm"); catch; end
conn.query("sql", "", "CREATE GRAPH NAMESPACE crm");

conn.query("cypher", "crm", "CREATE (user1:customer {id: 1, name: 'Alice'}),(user2:customer {id: 2, name: 'Bob'})," + ...
    "(user1)-[:KNOWS]->(user2)");

conn.query("sql", "", "SELECT JSON_VALUE(properties, 'lax $.name') AS user_name FROM crm.customer")