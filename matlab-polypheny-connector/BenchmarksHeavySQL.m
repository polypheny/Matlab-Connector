clear all; close all; clc;
%% Polypheny SQL Benchmark - Wide Schema Scalability
% Tests performance across varying column counts (2, 10, 100, 1000)

colCounts = [2, 2, 4, 8, 16, 32, 64, 128, 256];
N = 4000; % Fixed row count for consistency
results = zeros(length(colCounts), 2); % [InsertTime, SelectTime]

conn = polypheny.Polypheny("localhost", 20590, "pa", "");

fprintf('Starting Scalability Benchmarks (N=%d)...\n', N);

for i = 1:length(colCounts)
    cols = colCounts(i);
    fprintf('Testing %d columns...\n', cols);
    
    % 1. Setup Dynamic Schema
    try 
        conn.query("sql", "", "DROP NAMESPACE IF EXISTS bench_ns");
    catch ME
    end
    conn.query("sql", "", "CREATE NAMESPACE bench_ns");
    
    % Build Create Statement dynamically
    createCmd = "CREATE TABLE bench_ns.wide_table (id INT PRIMARY KEY";
    for c = 1:cols-1
        createCmd = createCmd + ", col" + c + " VARCHAR(50)";
    end
    createCmd = createCmd + ")";

    disp(createCmd);
    i
    conn.query("sql", "bench_ns", createCmd);
    
    % 2. Benchmark Insert
    % Build Insert Statement dynamically
    vals = repmat("'data'", 1, cols-1);
    vals = strjoin(vals, ", ");
    insertCmd = "INSERT INTO bench_ns.wide_table VALUES (%d, " + vals + ")";
    
    queries = cell(N, 1);
    for j = 1:N
        queries{j} = sprintf(char(insertCmd), j);
    end
    
    tic;
    try
        conn.queryBatch("sql", "bench_ns", queries);
    catch ME
    end
    results(i, 1) = toc;
    
    % 3. Benchmark Select
    tic;
    r = conn.query("sql", "bench_ns", "SELECT * FROM bench_ns.wide_table");
    results(i, 2) = toc;
    
    fprintf('  Insert: %.2fs | Select: %.2fs\n', results(i, 1), results(i, 2));
end

% 4. Plotting
figure('Color', 'w', 'Name', 'Polypheny Column Scalability');
plot(colCounts, results(:, 1), '-o', 'LineWidth', 2); hold on;
plot(colCounts, results(:, 2), '-s', 'LineWidth', 2);
grid on;
xlabel('Number of Columns');
ylabel('Time (seconds)');
legend('Batch Insert', 'Select All', 'Location', 'northwest');
title(['Scalability: Fixed Rows (N=', num2str(N), ') vs Column Count']);

% 5. Cleanup
conn.query("sql", "", "DROP TABLE IF EXISTS bench_ns.wide_table");
conn.query("sql", "", "DROP NAMESPACE IF EXISTS bench_ns");
conn.close();