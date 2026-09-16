clear all; close all; clc; clear java
%% Polypheny SQL Benchmark Script
% Setup and Benchmark for Polypheny-MATLAB Connector

% 1. Initialization
rowCounts = [500, 500, 1000, 2000, 4000, 8000, 16000, 32000, 64000, 128000];
insertTimes = zeros(length(rowCounts), 1);
selectTimes = zeros(length(rowCounts), 1);

conn = polypheny.Polypheny("localhost", 20590, "pa", "");

% 2. Clean/Prepare environment
try
    conn.query("sql", "", "DROP NAMESPACE IF EXISTS bench_ns");
catch ME
end

conn.query("sql", "", "CREATE NAMESPACE bench_ns");
conn.query("sql", "bench_ns", "CREATE TABLE bench_ns.bench_table (id INT PRIMARY KEY, val VARCHAR(100))");

fprintf('Starting SQL Benchmarks...\n');

% 3. Run Benchmarks
for i = 1:length(rowCounts)
    N = rowCounts(i);
    fprintf('Running N = %d...\n', N);
    
    % Clear table
    conn.query("sql", "bench_ns", "DELETE FROM bench_ns.bench_table");
    
    % Prepare Batch
    queries = cell(N, 1);
    for j = 1:N
        queries{j} = sprintf('INSERT INTO bench_ns.bench_table VALUES (%d, ''data_%d'')', j, j);
    end
    
    % Measure Batch Insert
    tic;
    conn.queryBatch("sql", "bench_ns", queries);
    insertTimes(i) = toc;
    
    % Measure Select All
    tic;
    r = conn.query("sql", "bench_ns", "SELECT * FROM bench_ns.bench_table");
    selectTimes(i) = toc;
    
    fprintf('  Insert: %.2fs | Select: %.2fs\n', insertTimes(i), selectTimes(i));
end

% 4. Plotting
figure('Color', 'w', 'Name', 'Polypheny Benchmark');
plot(rowCounts, insertTimes, '-o', 'LineWidth', 2); hold on;
plot(rowCounts, selectTimes, '-s', 'LineWidth', 2);
grid on;
xlabel('Number of Rows (N)');
ylabel('Time (seconds)');
legend('Batch Insert Time', 'Select All Time', 'Location', 'northwest');
title('Polypheny SQL Performance');

% 5. Final Cleanup (Robust)
fprintf('Cleaning up benchmarks...\n');
try
    % Use IF EXISTS to avoid RuntimeExceptions if already dropped
    conn.query("sql", "", "DROP TABLE IF EXISTS bench_ns.bench_table");
    conn.query("sql", "", "DROP NAMESPACE IF EXISTS bench_ns");
catch ME
    fprintf('Cleanup note: %s\n', ME.message);
end
conn.close();
fprintf('Benchmarks complete. Cleanup finished.\n');