% =============================================================
% Example: Epidemiological Database Integration via Polypheny
% =============================================================

%% Prepare Polypheny/ Database
clc; clear all; close all;
conn = polypheny.Polypheny("localhost",20590,"pa","");

% Create namespace and table
conn.query("sql","", "DROP NAMESPACE IF EXISTS epidemiology");
conn.query("sql","", "CREATE NAMESPACE epidemiology");

    sql = [
        'CREATE TABLE epidemiology.patients (' ...
        'patient_id INT NOT NULL, ' ...
        'hospital VARCHAR(100), ' ...
        'name VARCHAR(100), ' ...
        'age INT, ' ...
        'sex VARCHAR(1), ' ...
        'infection_date VARCHAR(100), ' ...
        'variant VARCHAR(50), ' ...
        'vaccinated VARCHAR(100), ' ...
        'hospitalized VARCHAR(100), ' ...
        'icu VARCHAR(100), ' ...
        'recovered VARCHAR(100), ' ...
        'death VARCHAR(100), ' ...
        'PRIMARY KEY(patient_id))'
    ];

conn.query("sql","epidemiology", sql);


%% Generate sample data
patients = {
    1,"Universitätsspital Basel","Alice Keller",34,"F",'2025-03-15',"Omicron",'true','true','false','true','false';
    2,"Universitätsspital Basel","Luca Schmidt",56,"M",'2025-03-14',"Omicron",'false','true','true','false','false';
    3,"Universitätsspital Basel","Elena Baumann",67,"F",'2025-03-20',"Delta",'true','false','false','true','false';
    4,"Universitätsspital Basel","Jonas Schmid",45,"M",'2025-03-19',"Omicron",'true','true','false','true','false';
    5,"Inselspital Bern","Miriam Weber",29,"F",'2025-03-16',"Omicron",'true','false','false','true','false';
    6,"Inselspital Bern","Tobias Kunz",50,"M",'2025-03-18',"Omicron",'false','true','true','false','false';
    7,"Inselspital Bern","Sarah Müller",73,"F",'2025-03-21',"Delta",'true','true','false','false','true';
    8,"Lausanne University Hospital","Pierre France",60,"M",'2025-03-11',"Omicron",'true','true','false','true','false';
    9,"Lausanne University Hospital","Marie Curie",33,"F",'2025-03-09',"Omicron",'true','false','false','true','false';
    10,"Lausanne University Hospital","Albert Einstein",71,"M",'2025-03-10',"Delta",'false','true','true','false','true';
    11,"Lausanne University Hospital","Clara Seifert",41,"F",'2025-03-17',"Omicron",'true','true','false','true','false';
    12,"Lausanne University Hospital","Reno Callier",48,"M",'2025-03-12',"Omicron",'false','false','false','true','false';
    13,"USZ Zürich","Lea Müller",22,"F",'2025-03-22',"Omicron",'true','false','false','true','false';
    14,"USZ Zürich","Maximilian Frei",65,"M",'2025-03-13',"Delta",'false','true','true','false','true';
    15,"USZ Zürich","Sven Reichelt",38,"M",'2025-03-15',"Omicron",'true','false','false','true','false';
    16,"USZ Zürich","Nina Keller",52,"F",'2025-03-14',"Omicron",'true','true','false','true','false';
    17,"USZ Zürich","Max Kekule",47,"M",'2025-03-16',"Omicron",'false','true','false','true','false';
    18,"USZ Zürich","Hans Franz",36,"F",'2025-03-17',"Omicron",'true','false','false','true','false';
    19,"Kantonsspital St. Gallen","Tom Seifert",40,"M",'2025-03-19',"Omicron",'true','true','false','true','false';
    20,"Kantonsspital St. Gallen","Lina Graf",27,"F",'2025-03-20',"Omicron",'true','false','false','true','false';
    21,"Kantonsspital St. Gallen","Roman Huber",59,"M",'2025-03-21',"Delta",'true','true','false','false','true';
    22,"Kantonsspital St. Gallen","Elena Teich",64,"F",'2025-03-22',"Omicron",'false','true','true','false','false';
    23,"Kantonsspital St. Gallen","Joel Imhof",33,"M",'2025-03-23',"Omicron",'true','false','false','true','false';
    24,"Kantonsspital St. Gallen","Anja Herzog",46,"F",'2025-03-24',"Omicron",'true','true','false','true','false';
    25,"Kantonsspital St. Gallen","Simon Brunner",51,"M",'2025-03-25',"Omicron",'true','false','false','true','false';
    26,"Inselspital Bern","Carla Senk",68,"F",'2025-03-12',"Delta",'false','true','true','false','true';
    27,"Inselspital Bern","Jonas Müller",37,"M",'2025-03-13',"Omicron",'true','false','false','true','false';
    28,"Lausanne University Hospital","Alex Martin",43,"M",'2025-03-16',"Omicron",'true','false','false','true','false';
    29,"USZ Zürich","Nina Kuhn",31,"F",'2025-03-18',"Omicron",'true','false','false','true','false';
    30,"Universitätsspital Basel","Felix Meier",49,"M",'2025-03-20',"Omicron",'true','true','false','true','false';
};

% Stringify inputs
queries1 = cell(size(patients,1),1);
for i = 1:size(patients,1)
    row = patients(i,:);
    queries1{i} = sprintf( ...
        "INSERT INTO epidemiology.patients VALUES (%d,'%s','%s',%d,'%s', '%s','%s','%s','%s','%s','%s','%s')", ...
        row{1}, row{2}, row{3}, row{4}, row{5}, row{6}, row{7}, ...
        string(row{8}), string(row{9}), string(row{10}), string(row{11}), string(row{12}) );
end
% Batch query
conn.queryBatch("sql","epidemiology",queries1);

%% Example 1: Query all male patients from epidemiology DB
T_males = conn.query("sql","epidemiology", ...
    "SELECT * FROM epidemiology.patients WHERE sex = 'M' ORDER BY hospital, patient_id");
disp(T_males)

columnNames = T_males.Properties.VariableNames
T_dead = T_males(strcmp(T_males.death, 'true'), :);
disp(T_dead)

%% Example 2: analytical query -> Get cumulated patients: total, ICU and Deaths
T_patients_icu_deaths = conn.query("sql","epidemiology", ...
    "SELECT hospital, COUNT(*) AS total_patients, " + ...
    "SUM(CASE WHEN icu = 'true' THEN 1 ELSE 0 END) AS icu_cases, " + ...
    "SUM(CASE WHEN death = 'true' THEN 1 ELSE 0 END) AS deaths " + ...
    "FROM epidemiology.patients GROUP BY hospital ORDER BY total_patients DESC")



%% =============================================================
%% NEW: Hybrid SIR ODE Simulation
%% =============================================================

% --- PART A: Relational SQL (The Initial State) ---
% We pull the starting numbers from our SQL table
T_raw = conn.query("sql","epidemiology", ...
    "SELECT hospitalized, recovered FROM epidemiology.patients");

N  = height(T_raw);
I0 = sum(string(T_raw.hospitalized) == "true");
R0 = sum(string(T_raw.recovered) == "true");
S0 = N - I0 - R0;

% --- PART B: Document Mongo (The Model Configuration) ---
% We store the 'Physics' and 'Solver Settings' in a Document
conn.query("mongo","demo", 'db.ode_config.drop()');
conn.query("mongo","demo", 'db.createCollection("ode_config")');
conn.query("mongo","demo", 'db.ode_config.insertOne({"experiment_name": "SIRS_Baseline","params": {"beta": 0.5, "gamma": 0.2}, "time": [0, 100], "solver_settings": {"tolerance": 0.000001}})');

% Fetch and Decode
config_json = conn.query("mongo","demo", 'db.ode_config.find({"experiment_name": "SIRS_Baseline"})');
config = jsondecode(config_json);
p = config.params;

% --- PART C: The Computation ---
sir_ode = @(t, y) [
    -p.beta * y(1) * y(2) / N; ...           % dS/dt
     p.beta * y(1) * y(2) / N - p.gamma * y(2); % dI/dt
     p.gamma * y(2)                          % dR/dt
];

options = odeset('RelTol', config.solver_settings.tolerance);
[t, y] = ode45(sir_ode, config.time, [S0; I0; R0], options);

% --- PART D: Visualizing the Hybrid Result ---
figure('Color', 'w');
plot(t, y, 'LineWidth', 2);
grid on;
title(['Hybrid SIR Model: ' config.experiment_name]);
legend('Susceptible (from SQL)', 'Infected (from SQL)', 'Recovered (from SQL)');
xlabel('Days'); ylabel('Population');

fprintf('Demo Finished. ODE initialized with SQL data and configured via Mongo Document.\n');






































%% Benchmark Batching
% Clean previous test space
conn.query("sql","", "DROP NAMESPACE IF EXISTS perf_test");
conn.query("sql","", "CREATE NAMESPACE perf_test");

% Create a wider table to make parsing non-trivial
conn.query("sql","perf_test", ...
    "CREATE TABLE perf_test.patients (" + ...
    "id INT PRIMARY KEY, " + ...
    "name VARCHAR(100), " + ...
    "age INT, " + ...
    "weight DOUBLE, " + ...
    "diagnosis VARCHAR(100), " + ...
    "admission VARCHAR(100), " + ...
    "notes VARCHAR(500))");

% --- Prepare data & SQL outside the timed blocks ---
N = 5000;                         % increase to amplify differences
rng(0);
names   = "Patient" + string(1:N);
ages    = 30 + mod(1:N,40);
weights = 60 + 20*rand(1,N);
diagnosis    = "Common cold";
admission     = "2025-01-01";

% Precompute INSERT statements (cell array of strings)
queries2 = arrayfun(@(i) sprintf( ...
    "INSERT INTO perf_test.patients VALUES (%d,'%s',%d,%.2f,'%s', '%s','Note %d lorem ipsum')", ...
    i, names(i), ages(i), weights(i), diagnosis, admission, i), ...
    1:N, "UniformOutput", false);

% Warm-up (JIT/connection, not timed)
conn.query("sql","perf_test", "INSERT INTO perf_test.patients VALUES (999999,'Warmup',0,0.0,'x', '2025-01-01','x')");
conn.query("sql","perf_test", "DELETE FROM perf_test.patients WHERE id=999999");

% --- 1) Individual inserts (no transaction) ---
tic
for i = 1:N
    conn.query("sql","perf_test", queries2{i});
end
t_individual = toc;

% Reset table
conn.query("sql","perf_test","DELETE FROM perf_test.patients");

% --- 2) Batch inserts (driver-side batching) ---
tic
conn.queryBatch("sql","perf_test", queries2);
t_batch = toc;

% --- Report ---
fprintf('\nRows: %d\n', N);
fprintf('Individual inserts (no txn): %.3f s\n', t_individual);
fprintf('Batch inserts:               %.3f s\n', t_batch);
fprintf('Speedup (individual/batch):  %.2fx\n', t_individual / t_batch);

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%% Demonstrate MongoQL (Document Model: Epidemiology)

%% Example 1: Common structure
conn.query("mongo","demo", 'db.patients_mongo.drop()');
conn.query("mongo","demo", 'db.createCollection("patients_mongo")');
conn.query("mongo","demo", ...
    'db.patients_mongo.insertOne({"name":"Alice Keller","age":34,"sex":"F","hospital":{"name":"Universitätsspital Basel","address":{"city":"Basel","zip":4051}},"infection_date":"2025-03-15","variant":"Omicron","vaccinated":true,"icu":true,"recovered":true,"death":false})');
conn.query("mongo","demo", ...
    'db.patients_mongo.insertOne({"name":"Luca Schmidt","age":56,"sex":"M","hospital":{"name":"Universitätsspital Basel","address":{"city":"Basel","zip":4051}},"infection_date":"2025-03-14","variant":"Omicron","vaccinated":false,"icu":true,"recovered":false,"death":true})');
conn.query("mongo","demo", ...
    'db.patients_mongo.insertOne({"name":"Marie Curie","age":33,"sex":"F","hospital":{"name":"Lausanne University Hospital","address":{"city":"Lausanne","zip":1011}},"infection_date":"2025-03-09","variant":"Omicron","vaccinated":true,"icu":false,"recovered":true,"death":false})');
% Query all documents
docs_all = conn.query("mongo","demo",'db.patients_mongo.find({})');
disp("docs_all (encoded):");
disp(docs_all);

% Decode JSON in MATLAB
decoded_all = jsondecode(docs_all);
disp("decoded_all (decoded) =");
disp(decoded_all);


% Logical indexing: pick all documents where icu == true
icu_patients = decoded_all([decoded_all.icu] == true);

disp("ICU patients (filtered locally):");
disp(icu_patients);

%% Example 2: Mixed structure
% Insert a few patient documents (JSON-style)
conn.query("mongo","demo", 'db.patients_mongo.drop()');
conn.query("mongo","demo", 'db.createCollection("patients_mongo")');


conn.query("mongo","demo", ...
    'db.patients_mongo.insertOne({"_id":1,"name":"Alice Keller","age":34,"hospital":{"name":"Universitätsspital Basel","address":{"city":"Basel","zip":4051}},"visits":[{"date":"2025-03-15","reason":"flu"},{"date":"2025-06-20","reason":"checkup"}],"metadata":{"insurance":"AOK","allergies":["penicillin","nuts"]}})');
conn.query("mongo","demo", ...
    'db.patients_mongo.insertOne({"_id":2,"name":"Luca Schmidt","icu":true,"diagnoses":["COVID-19","pneumonia"],"treatment":{"medication":["Remdesivir"],"ventilation":true}})');
conn.query("mongo","demo", ...
    'db.patients_mongo.insertOne({"_id":3,"name":"Marie Curie","recovered":true,"vaccinated":true,"travel_history":["Paris","Basel","London"],"notes":{"doctor":"Dr. Frei","summary":"Mild symptoms"}})');

% Query all documents
docs_all = conn.query("mongo","demo",'db.patients_mongo.find({})');
disp("docs_all (encoded):");
disp(docs_all);

% Decode JSON in MATLAB
decoded_all = jsondecode(docs_all);
disp("decoded_all (decoded) =");
disp(decoded_all);

% Show field names (structure layout)
decoded_all{1}.metadata
decoded_all{1}.metadata.insurance
decoded_all{1}.metadata.allergies


%% Close
conn.close();