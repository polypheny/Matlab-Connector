clear all; close all; clc; clear java;
%% Polypheny Cross-Model Join Benchmark
% Compares cross-model join vs naive approach at increasing dataset sizes

rowCounts = [500, 1000, 2000, 4000, 8000, 16000, 32000];
crossmodelTimes = zeros(length(rowCounts), 1);
naiveTimes      = zeros(length(rowCounts), 1);
crossmodelRows  = zeros(length(rowCounts), 1);
naiveRows       = zeros(length(rowCounts), 1);

conn = polypheny.Polypheny("localhost", 20590, "pa", "");

% Setup
try conn.query("sql","","DROP TABLE IF EXISTS bench_ns.bench_table"); catch; end
try conn.query("sql","","DROP NAMESPACE IF EXISTS bench_ns"); catch; end
try conn.query("mongo","bench_mongo","db.bench_collection.drop()"); catch; end
try conn.query("sql","","DROP NAMESPACE IF EXISTS bench_mongo"); catch; end

conn.query("sql","","CREATE RELATIONAL NAMESPACE bench_ns");
conn.query("sql","","CREATE TABLE bench_ns.bench_table (id INT NOT NULL, val VARCHAR(100), PRIMARY KEY(id))");
conn.query("sql","","CREATE DOCUMENT NAMESPACE IF NOT EXISTS bench_mongo");
conn.query("mongo","bench_mongo",'db.createCollection("bench_collection")');

fprintf('Starting Cross-Model Join Benchmark...\n');

for i = 1:length(rowCounts)
    N = rowCounts(i);
    fprintf('Running N = %d...\n', N);

    % Clear data
    conn.query("sql","","DELETE FROM bench_ns.bench_table");
    try conn.query("mongo","bench_mongo",'db.bench_collection.deleteMany({})'); catch, end;

    % Insert SQL rows
    sqlQueries = cell(N,1);
    for j = 1:N
        sqlQueries{j} = sprintf("INSERT INTO bench_ns.bench_table VALUES (%d, 'data_%d')", j, j);
    end
    conn.queryBatch("sql","",sqlQueries);

    % Insert MongoDB docs
    mongoQueries = cell(N,1);
    for j = 1:N
        mongoQueries{j} = sprintf('db.bench_collection.insertOne({"id":%d,"val":"data_%d"})', j, j);
    end
    conn.queryBatch("mongo","bench_mongo",mongoQueries);

    % Cross-model join timing
    tic;
    result = conn.query("sql","", ...
        "SELECT t.id, t.val, JSON_VALUE(m.d, 'lax $.val') AS mval " + ...
        "FROM bench_ns.bench_table t " + ...
        "JOIN bench_mongo.bench_collection m " + ...
        "ON t.val = JSON_VALUE(m.d, 'lax $.val')");
    crossmodelTimes(i) = toc;
    crossmodelRows(i)  = height(result);
    fprintf('  Cross-model: %.2fs (%d rows)\n', crossmodelTimes(i), crossmodelRows(i));

    % Naive approach timing -> query all and join in matlab
    tic;
    sql_data   = conn.query("sql","","SELECT id, val FROM bench_ns.bench_table");
    mongo_data = conn.query("mongo","bench_mongo",'db.bench_collection.find({})');
    if isstruct(mongo_data)
        mongo_ids = [mongo_data.id]';
        mongo_val = string({mongo_data.val}');
    else
        mongo_ids = cellfun(@(d) d.id, mongo_data);
        mongo_val = string(cellfun(@(d) d.val, mongo_data, 'UniformOutput', false));
    end
    mongo_table = table(mongo_ids, mongo_val, 'VariableNames', {'id','mval'});
    joined = innerjoin(sql_data, mongo_table, 'Keys', 'id');
    naiveTimes(i) = toc;
    naiveRows(i)  = height(joined);
    fprintf('  Naive:       %.2fs (%d rows)\n', naiveTimes(i), naiveRows(i));
end

% Plotting
figure('Color','w','Name','Cross-Model Join Benchmark');
plot(rowCounts, crossmodelTimes, '-o', 'LineWidth', 2); hold on;
plot(rowCounts, naiveTimes,      '-s', 'LineWidth', 2);
grid on;
xlabel('Dataset Size (N)');
ylabel('Time (seconds)');
legend('Cross-Model Join', 'Naive Approach', 'Location', 'northwest');
title('Polypheny Cross-Model Join vs Naive Approach');

% Cleanup
try
    conn.query("sql","","DROP TABLE IF EXISTS bench_ns.bench_table");
    conn.query("sql","","DROP NAMESPACE IF EXISTS bench_ns");
    conn.query("mongo","bench_mongo",'db.bench_collection.drop()');
    conn.query("sql","","DROP NAMESPACE IF EXISTS bench_mongo");
catch ME
    fprintf('Cleanup note: %s\n', ME.message);
end
conn.close();
fprintf('Benchmark complete.\n');