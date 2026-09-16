clear all; close all; clc; clear java

% 1. Setup connection
db = polypheny.Polypheny('localhost', 20590, 'pa', '');
% Connect and recreate the table properly with a Primary Key

% 1. Drop it if it's currently broken/empty
try
    db.query('sql', 'public', 'DROP TABLE employees');
catch
%% 
    % Table might not exist, ignore
end

% 2. Create it properly with a Primary Key
db.query('sql', 'public', 'CREATE TABLE employees (id INTEGER PRIMARY KEY, name VARCHAR(255))');

db.close();
disp('Table created with Primary Key successfully.');
% 2. Prepare Data (SQL Batch)
% Ensure your table exists first: CREATE TABLE employees (id INT, name VARCHAR(255))
queries = {};
for i = 1:500
    % Generate a batch of INSERT statements
    queries{end+1} = sprintf('INSERT INTO employees (id, name) VALUES (%d, ''User_%d'')', i, i);
end

% 3. Execute batch insert
fprintf('Inserting 500 rows...\n');
db.queryBatch('sql', 'public', queries);
disp('Batch insert complete.');

db.close();

% Launch the UI
app = PolyphenyApp('localhost', 20590, 'pa', '');

% --- TO TEST IT WITHOUT CLICKING ---
% You can trigger the UI actions programmatically from here to watch it pop
% 1. Set the values for the app
app.LanguageDropDown.Value = 'sql';
app.NamespaceEditField.Value = 'public';
app.QueryEditField.Value = 'SELECT * FROM employees ORDER BY id ASC';

% 2. Programmatically click the buttons
app.InitButtonPushed();   % Initializes the stream
app.FetchButtonPushed();  % Fetch 100 rows
app.FetchButtonPushed();  % Fetch next 100 rows
% Watch your UI window—the table will update and scroll to the bottom.