clc;clear all; close all
%% Setup
conn = polypheny.Polypheny('localhost', 20590, 'pa', '');

%% 1. Create namespace and table
try conn.query('sql', '', 'DROP NAMESPACE IF EXISTS ebola_patients_info'); catch, end;
conn.query('sql', '', 'CREATE RELATIONAL NAMESPACE IF NOT EXISTS ebola_patients_info');

conn.query('sql', '', [...
    'CREATE TABLE IF NOT EXISTS ebola_patients.patients (' ...
    '    patient_id        VARCHAR(36)  NOT NULL,' ...
    '    age               INTEGER,' ...
    '    sex               INTEGER,' ...
    '    healthcare_worker INTEGER,' ...
    '    outcome           INTEGER,' ...
    '    PRIMARY KEY (patient_id)' ...
    ')']);

%% 2. Load CSV
data = readtable('ebola_sql.csv', 'TextType', 'string');
fprintf('Loaded %d rows\n', height(data));
tic;
%% 3. Insert in chunks
chunkSize = 5000;
nRows     = height(data);
nChunks   = ceil(nRows / chunkSize);

for c = 1:nChunks
    startIdx = (c-1)*chunkSize + 1;
    endIdx   = min(c*chunkSize, nRows);
    chunk    = data(startIdx:endIdx, :);

    queries = cell(height(chunk), 1);
    for i = 1:height(chunk)
        queries{i} = sprintf(...
            "INSERT INTO ebola_patients.patients VALUES ('%s', %d, %d, %d, %d)", ...
            chunk.patient_id(i), ...
            chunk.age(i), ...
            chunk.sex(i), ...
            chunk.healthcare_worker(i), ...
            chunk.outcome(i));
    end

    conn.queryBatch('sql', '', queries);

    if mod(c, 10) == 0
        fprintf('Inserted chunk %d/%d (%d rows done)\n', c, nChunks, endIdx);
    end
end
time = toc;
fprintf('Done. %d rows inserted.\n', nRows);


%% assert that the patients >14 actually make 
conn.query("sql", "", "SELECT COUNT(*) AS total, SUM(CASE WHEN age > 14 THEN 1 ELSE 0 END) " + ...
    "AS age_over_14,CAST(SUM(CASE WHEN age > 14 THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*)" + ...
    "AS fraction FROM ebola_patients.patients ")
conn.close();