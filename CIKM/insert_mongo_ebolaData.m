clc; close all; clear all;
%% Setup
conn = polypheny.Polypheny('localhost', 20590, 'pa', '');
tic;
%% 1. Create namespace and collection
try conn.query('sql', '', 'DROPNAMESPACE IF EXISTS ebola_patients_symptoms'); catch, end;
conn.query('sql', '', 'CREATE DOCUMENT NAMESPACE IF NOT EXISTS ebola_patients_symptoms');
conn.query('mongo', 'ebola_patients_symptoms', ...
    'db.createCollection("symptoms")');

%% 2. Load JSONL file — one JSON document per line
fid = fopen('ebola_mongo.jsonl', 'r');
lines = {};
tline = fgetl(fid);
while ischar(tline)
    lines{end+1} = tline; %#ok<AGROW>
    tline = fgetl(fid);
end
fclose(fid);
fprintf('Loaded %d documents\n', numel(lines));

%% 3. Insert in chunks
chunkSize = 500;
nDocs     = numel(lines);
nChunks   = ceil(nDocs / chunkSize);

for c = 1:nChunks
    startIdx = (c-1)*chunkSize + 1;
    endIdx   = min(c*chunkSize, nDocs);
    chunk    = lines(startIdx:endIdx);

    queries = cell(numel(chunk), 1);
    for i = 1:numel(chunk)
        % Each line is already a valid JSON document
        % Wrap it in an insertOne MQL call
        queries{i} = sprintf('db.symptoms.insertOne(%s)', chunk{i});
    end

    conn.queryBatch('mongo', 'ebola_patients_symptoms', queries);

    if mod(c, 20) == 0
        fprintf('Inserted chunk %d/%d (%d docs done)\n', c, nChunks, endIdx);
    end
end
time = toc;
fprintf('Done. %d documents inserted.\n', nDocs);

%%
conn.query("mongo", "ebola_patients_symptoms", "db.symptoms.countDocuments({})")
conn.close();