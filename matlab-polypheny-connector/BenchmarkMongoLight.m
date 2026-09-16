%% 
clear all; close all; clc; clear java;
%% Polypheny MQL Benchmark - Row Scalability
rowCounts = [500, 1000, 2000, 4000, 8000, 16000, 32000];
insertTimes = zeros(length(rowCounts), 1);
selectTimes = zeros(length(rowCounts), 1);

conn = polypheny.Polypheny("localhost", 20590, "pa", "");

% Setup
try conn.query("sql", "", "DROP NAMESPACE IF EXISTS bench_ns"); catch; end
conn.query("sql", "", "CREATE DOCUMENT NAMESPACE IF NOT EXISTS bench_ns");
conn.query("mongo", "bench_ns", 'db.createCollection("bench_collection")');

fprintf('Starting MQL Row Benchmarks...\n');

for i = 1:length(rowCounts)
    N = rowCounts(i);
    fprintf('Running N = %d...\n', N);
    
    try conn.query("mongo", "bench_ns", 'db.bench_collection.deleteMany({})'); catch; end;
    
    queries = cell(N, 1);
    for j = 1:N
        queries{j} = sprintf('db.bench_collection.insertOne({"id":%d,"val":"data_%d"})', j, j);
    end
    
    tic;
    conn.queryBatch("mongo", "bench_ns", queries);
    insertTimes(i) = toc;
    % 3. Benchmark Select
    tic;
    result = conn.query("mongo", "bench_ns", 'db.bench_collection.find({})');
    selectTimes(i) = toc;
    tic;

    fprintf('  Insert: %.2fs | Select: %.2fs\n', insertTimes(i), selectTimes(i));
end

% Plotting
figure('Name', 'MQL Row Scalability');
plot(rowCounts, insertTimes, '-o', rowCounts, selectTimes, '-s', 'LineWidth', 2);
grid on; xlabel('Rows (N)'); ylabel('Time (s)');
legend('Insert', 'Select', 'Location', 'northwest');
title('Polypheny MQL Row Scalability');

% Cleanup
conn.query("sql", "", "DROP NAMESPACE IF EXISTS bench_ns");
conn.close();