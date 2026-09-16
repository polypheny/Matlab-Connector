classdef Polypheny < handle
% POLYPHENY MATLAB wrapper for the Polypheny Java connector. Wraps polyphenyconnector.PolyphenyConnection 
% and polyphenyconnector.QueryExecutor to run queries from MATLAB
    properties ( Access = private )
        polyConnection    % Java PolyphenyConnection
        queryExecutor     % Java QueryExecutor
        activeStatementId % Internal cursor for the pull-based architecture
        activeStreamLanguage    % Tracks if the current stream is sql/mongo/cypher

    end
    
    methods
        
        function PolyWrapper = Polypheny( host, port, user, password )
            % Polypheny( LANGUAGE, HOST, PORT, USER, PASSWORD ): Set up Java connection + executor
            % LANGUAGE:  The database language ( 'sql', 'mongo', 'cypher' )
            % HOST:      Database host ( e.g. 'localhost' )
            % PORT:      Database port ( integer )
            % USER:      Username
            % PASSWORD:  Password
            
            % This makes sure that Matlab sees Java classes supplied by the .jar files in the Matlabtoolbox PolyphenyConnector.mtlbx
            try
                if ~polypheny.Polypheny.hasPolypheny( )
                    startup( );
                end
                PolyWrapper.polyConnection = javaObject( "polyphenyconnector.PolyphenyConnection",host, int32( port ), user, password );
                PolyWrapper.queryExecutor = javaObject( "polyphenyconnector.QueryExecutor", PolyWrapper.polyConnection );
                PolyWrapper.activeStatementId = int32(0);
                PolyWrapper.activeStreamLanguage = "";
            catch ME %Matlab Exception
                disp( "Error: " + ME.message )
            end
                
        end
        

        
        function matlab_result = query( PolyWrapper, language, namespace, queryStr )
            % query( POLYWRAPPER, QUERYSTR ): Execute query via QueryExecutor.java
            % POLYWRAPPER:             The PolyWrapper Matlab object
            % LANGUAGE:                The language of the query string -> SQL, mongo, Cypher
            % QUERYSTR:                The queryStr set by the user
            % @return matlab_result:   The result of the query -> return type differs for SQL,Mongo and Cypher


            try
                

                switch lower( language )
                    case {"sql", "crossmodel"}
                        % Java returns: Object[] { String[] colNames, String[] typeNames, Object[] columns }
                        java_result = PolyWrapper.queryExecutor.executeSql( queryStr );
                        
                        if isempty( java_result )
                            matlab_result = table();
                            return;
                        end

                        % Unpack the "Heist" package
                        rawColNames = cell( java_result(1) ); % Raw column names directly from Java
                        colData  = cell( java_result(3) ); % This is an Object array of primitive arrays

                        if isempty( colData )
                            matlab_result = table();
                        else
                            % 1. Replace illegal characters and handle
                            % starting numbers using the makeValidName
                            % function
                            % e.g. ["id$", "id_"] -> ["id_", "id_"] 
                            cleanColNames = matlab.lang.makeValidName(rawColNames);
                            
                            % 2. De-duplicate name collisions e.g. ["id_", "id_"] -> ["id_1", "id_2"] 
                            cleanColNames = matlab.lang.makeUniqueStrings(cleanColNames, {}, namelengthmax);
                            
                            % Force cleanColNames to be a column cell array matching colData(:)
                            cleanColNames = cleanColNames(:); 
                            colDataVector = colData(:);

                            % Direct Table Construction via structures 
                            s = cell2struct( colDataVector, cleanColNames, 1 );
                            matlab_result = struct2table( s );
                        end

                    case "mongo"
                            java_result = PolyWrapper.queryExecutor.executeMongo( namespace, queryStr );
                            decodedData = jsondecode( string( java_result ) );
                            if isstruct(decodedData) && isfield(decodedData, 'updateCount')
                                matlab_result = decodedData.updateCount;
                            else
                                matlab_result = decodedData;
                            end
                    case "cypher"
                        % TODO: integrate once Cypher executor is ready
                        error( "Cypher not supported yet." );

                    otherwise
                        error( "Unsupported language: %s", language );
                end

            catch ME
                error( "Query execution failed: %s", ME.message );
            end
        end
        %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
        %                              STREAMING                          %
        %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

        % this is the push architecture (function pushes the batched data
        % out)
        function finalResult = processInBatches(PolyWrapper, language, namespace,  query, batchSize, userAlgorithmFcn, initialState)
            switch (lower (language))
                case "mongo"

                    % processInBatches runs a user-defined function over a massive dataset chunk-by-chunk.
                    
                    statementId = PolyWrapper.queryExecutor.executeAndGetId(language, namespace, query, batchSize);
                    currentState = initialState; % Pass in the user's starting variables
                    
                    try
                        while true
                            % 1. Fetch chunk
                            javaList = PolyWrapper.queryExecutor.pullNextMongoBatch(statementId, batchSize);
                            
                            if isempty(javaList) || javaList.size() == 0
                                break;
                            end
                            
                            % 2. Decode it
                            rawStrings = string(javaList);
                            decodedData = jsondecode(rawStrings);
        
                            % 3.Convert to a single table
                            currentBatch = struct2table(decodedData, 'AsArray', true);
                            
                            % 4. Run the User's algorithm
                            % Pass the current chunk and the rolling state into their function
                            currentState = userAlgorithmFcn(currentBatch, currentState);
                        end
                        
                    catch ME
                        PolyWrapper.queryExecutor.closeStatement(statementId);
                        rethrow(ME);
                    end
                    
                    % Clean up safely
                    PolyWrapper.queryExecutor.closeStatement(statementId);
                    finalResult = currentState;


                case {"sql", "crossmodel"}
                    % 1. Start the SQL Stream and apply batch/fetch size
                    hasResultSet = PolyWrapper.queryExecutor.executeAndGetSqlResultSet(query, batchSize);
                    currentState = initialState;
                    
                    % If it's an INSERT/UPDATE/DELETE, there is no stream to pull.
                    if ~hasResultSet
                        finalResult = currentState;
                        return;
                    end
                    
                    try
                        while true
                            % 2. Fetch the next chunk
                            java_result = PolyWrapper.queryExecutor.pullNextSqlBatch(batchSize);
                            
                            % 3. Check for end of stream
                            if isempty(java_result)
                                break;
                            end
                            
                            % Unpack the "Heist" package
                            rawColNames = cell(java_result(1)); 
                            colData     = cell(java_result(3)); 
                            
                            if isempty(colData)
                                break; 
                            end
                            
                            % Clean names and build the table (The speed demon approach)
                            cleanColNames = matlab.lang.makeValidName(rawColNames);
                            cleanColNames = matlab.lang.makeUniqueStrings(cleanColNames, {}, namelengthmax);
                            cleanColNames = cleanColNames(:); 
                            colDataVector = colData(:);
                            
                            s = cell2struct(colDataVector, cleanColNames, 1);
                            currentBatch = struct2table(s);
                            
                            % 4. Run the User's algorithm on the chunk
                            currentState = userAlgorithmFcn(currentBatch, currentState);
                        end
                    catch ME
                        % Fail safely and close the ResultSet/Statement
                        PolyWrapper.queryExecutor.closeSqlStream();
                        rethrow(ME);
                    end
                    
                    % Clean up safely if loop exits normally
                    PolyWrapper.queryExecutor.closeSqlStream();
                    finalResult = currentState;
                    
                otherwise
                    error("Unsupported language for batch processing: %s", language);

            end
        end


        function startQuery(PolyWrapper, language, namespace, query, batchSize)
            batchSize = int32(batchSize);
                    % 1. Clean up any previous query that might still be open
                    if ~isempty(PolyWrapper.activeStreamLanguage)
                        if strcmpi(PolyWrapper.activeStreamLanguage, "mongo") && PolyWrapper.activeStatementId ~= 0
                            PolyWrapper.queryExecutor.closeStatement(int32(PolyWrapper.activeStatementId));
                        elseif strcmpi(PolyWrapper.activeStreamLanguage, "sql") || strcmpi(PolyWrapper.activeStreamLanguage, "crossmodel")
                            PolyWrapper.queryExecutor.closeSqlStream();
                        end
                    end
                    
                    % 2. Store the language for fetchNextBatch
                    PolyWrapper.activeStreamLanguage = lower(language);
                    
                    % 3. Start the new query based on language
                    switch PolyWrapper.activeStreamLanguage
                        case "mongo"
                            PolyWrapper.activeStatementId = int32(PolyWrapper.queryExecutor.executeAndGetId(language, namespace, query, int32(batchSize)));
                        case {"sql", "crossmodel"}
                            hasResultSet = PolyWrapper.queryExecutor.executeAndGetSqlResultSet(query, int32(batchSize));
                            if ~hasResultSet
                                warning('SQL query did not return a result set (e.g., it was an INSERT/UPDATE).');
                            end
                        otherwise
                            error("Unsupported language for streaming: %s", language);
                    end
        end
        
        function matlabTable = fetchNextBatch(PolyWrapper, batchSize)
            batchSize = int32(batchSize);
            PolyWrapper.activeStatementId = int32(PolyWrapper.activeStatementId);
                    % 1. Check if a query is actually running
                    if isempty(PolyWrapper.activeStreamLanguage)
                        error('No active query. Please call startQuery first.');
                    end
                    
                    switch PolyWrapper.activeStreamLanguage
                        case "mongo"
                            if isempty(PolyWrapper.activeStatementId)
                                error('No active Mongo statement ID.');
                            end
                            
                            % 2. Fetch the chunk from the server
                            javaList = PolyWrapper.queryExecutor.pullNextMongoBatch(int32(PolyWrapper.activeStatementId), batchSize);
                            
                            % 3. Check for the end of the stream
                            if isempty(javaList) || javaList.size() == 0
                                % Automatically close and reset the cursor
                                PolyWrapper.queryExecutor.closeStatement(int32(PolyWrapper.activeStatementId));
                                PolyWrapper.activeStatementId = [];
                                PolyWrapper.activeStreamLanguage = []; % Reset state
                                matlabTable = table(); % Return empty
                                return;
                            end
                            
                            % 4. Decode the data
                            rawStrings = string(javaList);
                            decodedData = jsondecode(rawStrings);
                            matlabTable = struct2table(decodedData, 'AsArray', true);
                            
                        case {"sql", "crossmodel"}
                            % 2. Fetch the chunk from the server
                            java_result = PolyWrapper.queryExecutor.pullNextSqlBatch(batchSize);
                            
                            % 3. Check for end of stream
                            if isempty(java_result)
                                PolyWrapper.queryExecutor.closeSqlStream();
                                PolyWrapper.activeStreamLanguage = []; % Reset state
                                matlabTable = table(); % Return empty
                                return;
                            end
                            
                            % 4. Decode the data using the Heist package
                            rawColNames = cell(java_result(1)); 
                            colData     = cell(java_result(3)); 
                            
                            if isempty(colData)
                                matlabTable = table();
                                return;
                            end
                            
                            % Clean names and build the table (The speed demon approach)
                            cleanColNames = matlab.lang.makeValidName(rawColNames);
                            cleanColNames = matlab.lang.makeUniqueStrings(cleanColNames, {}, namelengthmax);
                            cleanColNames = cleanColNames(:); 
                            colDataVector = colData(:);
                            
                            s = cell2struct(colDataVector, cleanColNames, 1);
                            matlabTable = struct2table(s);
                            
                        otherwise
                            error("Unsupported language for streaming: %s", PolyWrapper.activeStreamLanguage);
                    end
            end



        %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
        %                          BATCHEXECUTION                         %
        %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
        function matlab_result = queryBatch( PolyWrapper, language, namespace, queryList )
            % queryBatch( POLYWRAPPER, QUERYLIST ): Execute batch of non-SELECT statements
            % QUERYLIST: A cell array of SQL strings ( INSERT, UPDATE, DELETE, etc. )
            %
            % Returns: int array with rows affected per statement

            if ~iscell( queryList )
                error( 'queryBatch expects a cell array of query strings' );
            end

            javaList = java.util.ArrayList();
            for i = 1:numel( queryList )
                javaList.add( string(queryList{i} ) );
            end

            switch lower(language)
                case {"sql", "crossmodel"}
                    java_result = PolyWrapper.queryExecutor.executeBatchSql( javaList );
                    %matlab_result = double(java_result(:))';
                    vals = double(java_result(:));   % convert Java int[] to MATLAB column vector
                    matlab_result = array2table(vals, 'VariableNames', {'RowsAffected'});

                case "mongo"
                    java_result = PolyWrapper.queryExecutor.executeBatchMongo( string(namespace), javaList );
                    matlab_result = jsondecode( string( java_result ) ); % outer list

                case "cypher"
                    error( "Batch execution for Cypher not yet implemented." );

                otherwise
                    error( "Unsupported language: %s", language );
            end

        end
        

        function close( PolyWrapper )
            % close( POLYWRAPPER ): Close the Java connection
            % POLYWRAPPER: The PolyWrapper Matlab object
            PolyWrapper.polyConnection.close( );
        end
    end

    methods ( Static )
        function flag = hasPolypheny( )
            % HASPOLYPHENY Returns true if Polypheny Java classes are available because the exist( 'polyphenyconnector.PolyphenyConnection','class' )
            % returns 8 if Matlab sees the Java class and 0 otherwise.
            flag = ( exist( 'polyphenyconnector.PolyphenyConnection','class' ) == 8 );
        end

    end

end
