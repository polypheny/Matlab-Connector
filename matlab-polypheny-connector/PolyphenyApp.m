classdef PolyphenyApp < matlab.apps.AppBase
    properties
        UIFigure           % The window
        DataTable          % The UI Table component
        InitButton         % Button to initialize the query on the server
        FetchButton        % Button to fetch next batch
        LanguageDropDown   % User selects 'mongo' or 'sql'
        QueryEditField     % User enters query here
        NamespaceEditField % User enters namespace here
        StatusLabel        % UI status text updates
        
        Connector          % Your Polypheny wrapper
    end
    
    methods (Access = public)
        function app = PolyphenyApp(host, port, user, password)
            app.createUI(host, port, user, password);
        end
    end
    
    methods (Access = public)
        function createUI(app, host, port, user, password)
            % Initialize Connector
            app.Connector = polypheny.Polypheny(host, port, user, password);
            
            app.UIFigure = uifigure('Name', 'Polypheny Pull Paging Simulator', 'Position', [100 100 650 480]);
            
            % Language Dropdown
            uilabel(app.UIFigure, 'Position', [20 430 80 20], 'Text', 'Language:');
            app.LanguageDropDown = uidropdown(app.UIFigure, 'Position', [90 430 100 25], ...
                'Items', {'mongo', 'sql'}, 'Value', 'mongo');
            
            % Namespace
            uilabel(app.UIFigure, 'Position', [210 430 80 20], 'Text', 'Namespace:');
            app.NamespaceEditField = uieditfield(app.UIFigure, 'text', 'Position', [290 430 100 25], 'Value', 'mongotest');
            
            % Query
            uilabel(app.UIFigure, 'Position', [20 395 100 20], 'Text', 'Query:');
            app.QueryEditField = uieditfield(app.UIFigure, 'text', 'Position', [90 395 500 25], 'Value', 'db.unittest_collection.find({})');
            
            % Table
            app.DataTable = uitable(app.UIFigure, 'Position', [20 90 600 280]);
            
            % Status
            app.StatusLabel = uilabel(app.UIFigure, 'Position', [20 55 500 20], 'Text', 'Status: Ready. Please click Initialize.');
            
            % Buttons
            app.InitButton = uibutton(app.UIFigure, 'Text', '1. Initialize Stream', ...
                'Position', [20 15 150 30], 'ButtonPushedFcn', @app.InitButtonPushed);
            
            app.FetchButton = uibutton(app.UIFigure, 'Text', '2. Fetch Next 100 Rows', ...
                'Position', [190 15 180 30], 'Enable', 'off', 'ButtonPushedFcn', @app.FetchButtonPushed);
        end
        
        function InitButtonPushed(app, ~, ~)
            try
                % Clear table data safely
                app.DataTable.Data = []; 
                
                lang = app.LanguageDropDown.Value;
                ns = app.NamespaceEditField.Value;
                q = app.QueryEditField.Value;
                batchSize = 100;
                
                % Initialize stream
                app.Connector.startQuery(lang, ns, q, batchSize);
                
                app.FetchButton.Enable = 'on';
                app.StatusLabel.Text = sprintf('Status: %s Stream initialized.', upper(lang));
            catch ME
                app.StatusLabel.Text = "Error during init: " + ME.message;
            end
        end
        
        function FetchButtonPushed(app, ~, ~)
            try
                % 1. Fetch the next batch
                newBatch = app.Connector.fetchNextBatch(100);
                
                % 2. Check for End of Stream
                if isempty(newBatch) || height(newBatch) == 0
                    app.StatusLabel.Text = 'Status: End of Stream. Click "Initialize" to restart.';
                    app.FetchButton.Enable = 'off';
                    
                    % IMPORTANT: Force the connector to reset its internal state 
                    % to prevent it from hanging on a closed stream
                    app.Connector.activeStatementId = [];
                    app.Connector.activeStreamLanguage = [];
                    return;
                end
                
                % 3. Replace the old 100 rows with the new 100 rows
                app.DataTable.Data = newBatch;
                
                % 4. UI Updates
                scroll(app.DataTable, 'top'); % Scroll to top since it's a new page
                app.StatusLabel.Text = 'Status: Displaying next 100 rows.';
                
            catch ME
                app.StatusLabel.Text = "Error: " + ME.message;
                % Ensure button is re-enabled if an error occurs so user can try again
                app.FetchButton.Enable = 'on'; 
            end
        end
    end
end