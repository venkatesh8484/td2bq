"""
TPT to BigQuery Stored Procedure Converter (Enhanced)
Converts Teradata TPT files to BigQuery SQL stored procedures
Handles IMPORT, EXPORT, and complex data transformation jobs
"""

import re
from google.cloud import storage
from google.cloud import bigquery
from pathlib import Path
import logging
from typing import Dict, List, Tuple, Optional
from enum import Enum

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class JobType(Enum):
    IMPORT = "import"
    EXPORT = "export"
    TRANSFORM = "transform"
    UNKNOWN = "unknown"


class TPTToBigQueryConverter:
    """Converts Teradata TPT and BTEQ files to BigQuery stored procedures"""
    
    def __init__(self, project_id: str, bucket_name: str, validate_sql: bool = False):
        self.project_id = project_id
        self.bucket_name = bucket_name
        self.validate_sql = validate_sql
        self.storage_client = storage.Client(project=project_id)
        self.bucket = self.storage_client.bucket(bucket_name)
        
        # Initialize BigQuery client for SQL validation
        if validate_sql:
            try:
                self.bq_client = bigquery.Client(project=project_id)
                # Test authentication with a simple query
                test_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
                self.bq_client.query("SELECT 1", job_config=test_config)
                print("✓ BigQuery SQL validation enabled")
            except Exception as e:
                print(f"⚠ BigQuery validation disabled - Authentication error: {str(e)[:100]}")
                print("  To enable validation in Vertex AI:")
                print("  1. Run: !gcloud auth application-default login")
                print("  2. Or use: from google.colab import auth; auth.authenticate_user()")
                self.validate_sql = False
                self.bq_client = None
        
    def list_tpt_files(self, input_folder: str) -> List[str]:
        """List all TPT files in the input folder"""
        blobs = self.bucket.list_blobs(prefix=input_folder)
        tpt_files = [blob.name for blob in blobs if blob.name.endswith('.tpt')]
        print(f"\nFound {len(tpt_files)} TPT file(s) in gs://{self.bucket_name}/{input_folder}")
        return tpt_files
    
    def list_bteq_files(self, input_folder: str) -> List[str]:
        """List all BTEQ files in the input folder"""
        blobs = self.bucket.list_blobs(prefix=input_folder)
        bteq_files = [blob.name for blob in blobs if blob.name.endswith('.bteq')]
        print(f"Found {len(bteq_files)} BTEQ file(s) in gs://{self.bucket_name}/{input_folder}")
        return bteq_files
    
    def read_tpt_file(self, blob_path: str) -> str:
        """Read TPT file content from GCS"""
        blob = self.bucket.blob(blob_path)
        content = blob.download_as_text()
        return content
    
    def identify_job_type(self, content: str) -> JobType:
        """Identify whether this is an IMPORT or EXPORT job"""
        # Look for EXPORT operator type
        if re.search(r'TYPE\s+EXPORT', content, re.IGNORECASE):
            return JobType.EXPORT
        # Look for LOAD operator type (import)
        elif re.search(r'TYPE\s+LOAD', content, re.IGNORECASE):
            return JobType.IMPORT
        # Look for DATACONNECTOR PRODUCER (reading from HDFS = import)
        elif re.search(r'DATACONNECTOR\s+PRODUCER', content, re.IGNORECASE):
            return JobType.IMPORT
        # Look for DATACONNECTOR CONSUMER (writing to HDFS = export)
        elif re.search(r'DATACONNECTOR\s+CONSUMER', content, re.IGNORECASE):
            return JobType.EXPORT
        else:
            return JobType.UNKNOWN
    
    def extract_job_name(self, content: str) -> str:
        """Extract job name from DEFINE JOB statement"""
        match = re.search(r'DEFINE\s+JOB\s+(\w+)', content, re.IGNORECASE)
        if match:
            return match.group(1)
        return "unnamed_job"
    
    def extract_variables(self, content: str) -> List[str]:
        """Extract all @ variables used in the TPT script"""
        variables = set(re.findall(r'@(\w+)', content))
        # Common variables mapping
        common_vars = {
            'workingDatabase': 'workingDatabase',
            'TdpId': 'tdpId',
            'UserName': 'userName',
            'UserPassword': 'userPassword',
            'filename': 'filename',
            'FileName': 'filename',
            'serveurhadoop': 'serveurhadoop',
            'CHAINE': 'chaine',
            'VERSION': 'version',
            'ParamStartDate': 'paramStartDate',
            'ParamEndDate': 'paramEndDate',
            'databaseSchema': 'databaseSchema'
        }
        result_vars = []
        seen = set()
        for v in sorted(variables):
            normalized = common_vars.get(v, v)
            if normalized not in seen:
                result_vars.append(normalized)
                seen.add(normalized)
        return result_vars
    
    def extract_dataset_name(self, content: str) -> str:
        """Extract dataset/database name from TPT file"""
        # Look for hardcoded database names in SQL statements
        db_patterns = [
            r'FROM\s+([A-Z_][A-Z0-9_]*)\.',
            r'INTO\s+([A-Z_][A-Z0-9_]*)\.',
            r'DELETE\s+FROM\s+([A-Z_][A-Z0-9_]*)\.',
            r'DROP\s+TABLE\s+([A-Z_][A-Z0-9_]*)\.',
        ]
        
        found_databases = set()
        for pattern in db_patterns:
            matches = re.findall(pattern, content, re.IGNORECASE | re.MULTILINE)
            found_databases.update([m.lower() for m in matches])
        
        # Exclude common system databases and test databases
        system_dbs = {'dbc', 'sys', 'syslib', 'systemfe', 'dwhcl_tpt'}
        user_dbs = found_databases - system_dbs
        
        # Prefer DWHCL if found
        if 'dwhcl' in found_databases:
            return 'dwhcl'
        
        if user_dbs:
            return sorted(user_dbs)[0]
        
        return None
    
    def extract_table_prefix(self, content: str) -> str:
        """Extract common table name prefix"""
        table_pattern = r'(?:FROM|INTO|TABLE)\s+(?:[A-Z_][A-Z0-9_]*\.)?([A-Z_][A-Z0-9_]*)'
        tables = re.findall(table_pattern, content, re.IGNORECASE)
        
        if tables:
            tables = [t.upper() for t in tables]
            if len(tables) == 1:
                parts = tables[0].split('_')
                if len(parts) > 1:
                    return '_'.join(parts[:2]).lower()
        
        return None
    
    def extract_schema(self, content: str) -> Dict[str, str]:
        """Extract schema definition from DEFINE SCHEMA"""
        schema = {}
        schema_match = re.search(
            r'DEFINE\s+SCHEMA\s+\w+.*?\((.*?)\);',
            content,
            re.IGNORECASE | re.DOTALL
        )
        
        if schema_match:
            schema_def = schema_match.group(1)
            fields = re.findall(r'(\w+)\s+(VARCHAR|CHAR|INTEGER|DECIMAL|DATE|TIMESTAMP)\(?\d*\)?', schema_def, re.IGNORECASE)
            for field_name, field_type in fields:
                bq_type = self.map_teradata_type_to_bigquery(field_type)
                schema[field_name] = bq_type
        
        return schema
    
    def map_teradata_type_to_bigquery(self, td_type: str) -> str:
        """Map Teradata data types to BigQuery types"""
        type_mapping = {
            'VARCHAR': 'STRING',
            'CHAR': 'STRING',
            'INTEGER': 'INT64',
            'INT': 'INT64',
            'SMALLINT': 'INT64',
            'BIGINT': 'INT64',
            'DECIMAL': 'NUMERIC',
            'NUMERIC': 'NUMERIC',
            'FLOAT': 'FLOAT64',
            'DATE': 'DATE',
            'TIMESTAMP': 'TIMESTAMP',
            'TIME': 'TIME',
            'BYTEINT': 'INT64',
            'CLOB': 'STRING',
            'BLOB': 'BYTES'
        }
        return type_mapping.get(td_type.upper(), 'STRING')
    
    def extract_export_query(self, content: str) -> Optional[str]:
        """Extract SELECT statement from EXPORT operator's SelectStmt attribute"""
        # Look for TYPE EXPORT operator with SelectStmt
        export_match = re.search(
            r'DEFINE\s+OPERATOR\s+\w+\s+TYPE\s+EXPORT.*?ATTRIBUTES\s*\((.*?)\);',
            content,
            re.IGNORECASE | re.DOTALL
        )
        
        if not export_match:
            return None
        
        attributes = export_match.group(1)
        
        # Extract SelectStmt - it can span multiple lines with concatenation
        select_stmt_match = re.search(
            r"VARCHAR\s+SelectStmt\s*=\s*'(.*?)'(?:\s*,|\s*\))",
            attributes,
            re.IGNORECASE | re.DOTALL
        )
        
        if select_stmt_match:
            query = select_stmt_match.group(1)
            # Handle string concatenation with ||
            query = re.sub(r"''\s*\|\|\s*''", "", query)  # Remove empty string concat
            # Replace double quotes used for escaping
            query = query.replace("''", "'")
            # Clean up line breaks and extra spaces
            query = re.sub(r'\s+', ' ', query).strip()
            return query
        
        return None
    
    def extract_all_steps(self, content: str) -> List[Dict]:
        """Extract ALL steps from TPT file, including DDL and data operations"""
        steps = []
        
        # Find all STEP keywords and manually parse to closing );
        # This handles nested parentheses properly
        step_starts = [(m.start(), m.group(1)) for m in re.finditer(r'STEP\s+(\w+)\s*\(', content, re.IGNORECASE)]
        
        for step_start, step_name in step_starts:
            # Find the opening ( after STEP name
            paren_start = content.find('(', step_start)
            if paren_start == -1:
                continue
            
            # Track parenthesis depth to find matching )
            depth = 1
            pos = paren_start + 1
            in_quote = False
            step_content_end = -1
            
            while pos < len(content) and depth > 0:
                char = content[pos]
                
                # Handle quotes - need to check for escaped quotes ''
                if char == "'":
                    if not in_quote:
                        in_quote = True
                    else:
                        # Check if this is an escaped quote ''
                        if pos + 1 < len(content) and content[pos + 1] == "'":
                            # Skip the escaped quote
                            pos += 1
                        else:
                            # End of quoted string
                            in_quote = False
                elif not in_quote:
                    if char == '(':
                        depth += 1
                    elif char == ')':
                        depth -= 1
                        if depth == 0:
                            # Check if next non-whitespace char is ;
                            next_pos = pos + 1
                            while next_pos < len(content) and content[next_pos] in ' \t\n\r':
                                next_pos += 1
                            if next_pos < len(content) and content[next_pos] == ';':
                                step_content_end = pos
                                break
                
                pos += 1
            
            if step_content_end > paren_start:
                step_content = content[paren_start + 1:step_content_end]
                
                # Debug: Check what we captured
                if len(step_content) < 50:
                    print(f"    ⚠ WARNING: Step '{step_name}' content very short ({len(step_content)} chars)")
                    print(f"    Content: {repr(step_content[:200])}")
                
                step_info = {
                    'step_name': step_name,
                    'operations': []
                }
                
                # Extract APPLY statements
                apply_match = re.search(
                    r'APPLY\s*\((.*?)\)\s*TO\s+OPERATOR',
                    step_content,
                    re.IGNORECASE | re.DOTALL
                )
                
                if not apply_match:
                    print(f"    ⚠ WARNING: No APPLY block found in step {step_name}")
                    print(f"    Step content length: {len(step_content)} chars")
                    print(f"    Preview: {step_content[:300]}...")
                
                if apply_match:
                    apply_content = apply_match.group(1)
                
                    # Extract SQL statements from APPLY content
                    statements = []
                
                    # Find all content between opening and closing quotes
                    pos = 0
                    while pos < len(apply_content):
                        # Find next opening quote
                        open_quote = apply_content.find("'", pos)
                        if open_quote == -1:
                            break
                    
                        # Now find the matching closing quote
                        close_quote = open_quote + 1
                        statement_content = []
                    
                        while close_quote < len(apply_content):
                            if apply_content[close_quote] == "'":
                                # Check if this is an escaped quote ''
                                if close_quote + 1 < len(apply_content) and apply_content[close_quote + 1] == "'":
                                    # Escaped quote - add single quote and skip both
                                    statement_content.append("'")
                                    close_quote += 2
                                    continue
                                else:
                                    # This is the closing quote
                                    break
                            else:
                                statement_content.append(apply_content[close_quote])
                                close_quote += 1
                    
                        # Extract the statement
                        if statement_content:
                            stmt_text = ''.join(statement_content).strip()
                            # Remove trailing semicolon if present
                            if stmt_text.endswith(';'):
                                stmt_text = stmt_text[:-1].strip()
                        
                            if stmt_text and stmt_text != ';':
                                statements.append(stmt_text)
                    
                        # Move past this quote pair
                        pos = close_quote + 1
                
                    # Process extracted statements
                    for stmt_text in statements:
                        if stmt_text:
                            stmt_type = self.identify_statement_type(stmt_text)
                            operation = {
                                'statement': stmt_text,
                                'type': stmt_type
                            }
                            step_info['operations'].append(operation)
            
            # Check if this step has a SELECT statement (for data loading)
            select_match = re.search(
                r'SELECT\s+(.*?)\s+FROM\s+OPERATOR',
                step_content,
                re.IGNORECASE | re.DOTALL
            )
            
            if select_match:
                step_info['has_data_flow'] = True
                step_info['select_clause'] = select_match.group(0)
                
                # Check if we already extracted the INSERT as an operation
                has_insert_op = any(op['type'] == 'INSERT' for op in step_info['operations'])
                if has_insert_op:
                    # Get the INSERT statement from operations
                    insert_op = next((op for op in step_info['operations'] if op['type'] == 'INSERT'), None)
                    if insert_op:
                        step_info['data_load_insert'] = insert_op['statement']
            
            steps.append(step_info)
        
        return steps
    
    def identify_statement_type(self, statement: str) -> str:
        """Identify the type of SQL statement"""
        stmt_upper = statement.upper().strip()
        if stmt_upper.startswith('DELETE'):
            return 'DELETE'
        elif stmt_upper.startswith('DROP'):
            return 'DROP'
        elif stmt_upper.startswith('INSERT'):
            return 'INSERT'
        elif stmt_upper.startswith('CREATE'):
            return 'CREATE'
        elif stmt_upper.startswith('SELECT'):
            return 'SELECT'
        else:
            return 'UNKNOWN'
    
    def convert_teradata_sql_to_bigquery(self, sql: str, is_export: bool = False) -> str:
        """Convert Teradata SQL syntax to BigQuery syntax"""
        
        # Convert date formatting functions
        # To_Char(field, 'yyyymmdd') -> FORMAT_DATE('%Y%m%d', field)
        sql = re.sub(
            r"To_Char\s*\(\s*([^,]+?)\s*,\s*['\"]yyyymmdd['\"]\s*\)",
            r"FORMAT_DATE('%Y%m%d', \1)",
            sql,
            flags=re.IGNORECASE
        )
        
        # To_Char(field, 'yyyy-mm-dd hh24:mi:ss') -> FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', field)
        sql = re.sub(
            r"To_Char\s*\(\s*([^,]+?)\s*,\s*['\"]yyyy-mm-dd hh24:mi:ss['\"]\s*\)",
            r"FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', \1)",
            sql,
            flags=re.IGNORECASE
        )
        
        # Cast(To_Timestamp(...) AS DATE) -> PARSE_TIMESTAMP or PARSE_DATE
        sql = re.sub(
            r"Cast\s*\(\s*To_Timestamp\s*\(['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*AS\s+DATE\s*\)",
            r"PARSE_DATE('%Y-%m-%d', '\1')",
            sql,
            flags=re.IGNORECASE
        )
        
        # CAST(field AS CLOB(n)) -> CAST(field AS STRING)
        sql = re.sub(
            r"CAST\s*\(\s*([^)]+?)\s+AS\s+CLOB\s*\(\d+\)\s*\)",
            r"CAST(\1 AS STRING)",
            sql,
            flags=re.IGNORECASE
        )
        
        # CAST(field AS CLOB) -> CAST(field AS STRING)
        sql = re.sub(
            r"CAST\s*\(\s*([^)]+?)\s+AS\s+CLOB\s*\)",
            r"CAST(\1 AS STRING)",
            sql,
            flags=re.IGNORECASE
        )
        
        # CAST(field AS VARCHAR(n)) -> CAST(field AS STRING)
        sql = re.sub(
            r"CAST\s*\(\s*([^)]+?)\s+AS\s+VARCHAR\s*\(\d+\)\s*\)",
            r"CAST(\1 AS STRING)",
            sql,
            flags=re.IGNORECASE
        )
        
        # CAST(... AS JSON(n)) -> CAST(... AS JSON) or just remove the size
        sql = re.sub(
            r"CAST\s*\(\s*([^)]+?)\s+AS\s+JSON\s*\(\d+\)\s*\)",
            r"CAST(\1 AS JSON)",
            sql,
            flags=re.IGNORECASE
        )
        
        # Replace || concatenation with CONCAT if mixed with strings
        # Keep || for simple cases as BigQuery supports it
        
        # DELETE FROM table ALL -> DELETE FROM table WHERE TRUE
        sql = re.sub(
            r"DELETE\s+FROM\s+([^\s;]+)\s+ALL\s*;",
            r"DELETE FROM \1 WHERE TRUE;",
            sql,
            flags=re.IGNORECASE
        )
        
        # TRIM function is the same in both
        # Keep other functions as-is for now
        
        return sql
    
    def generate_bigquery_procedure(self, 
                                    job_name: str,
                                    job_type: JobType,
                                    variables: List[str],
                                    steps: List[Dict],
                                    dataset_name: str,
                                    schema: Dict[str, str],
                                    export_query: Optional[str] = None) -> str:
        """Generate BigQuery SQL script from extracted components"""
        
        # For TPT files, just convert the DML statements (simpler approach)
        script = f"""-- ============================================================================
-- Converted from Teradata TPT to BigQuery
-- ============================================================================
-- Original job: {job_name}
-- Job type: {job_type.value}
-- Conversion date: {self.get_current_date()}
-- 
-- NOTE: This script contains ONLY the DML statements from TPT APPLY blocks
-- Execute these statements in sequence or integrate into your workflow
-- ============================================================================

"""
        
        # Handle EXPORT jobs specially
        if job_type == JobType.EXPORT and export_query:
            script += f"""-- ============================================================================
-- EXPORT OPERATION
-- ============================================================================
-- Original Teradata EXPORT query converted to BigQuery EXPORT DATA

-- OPTION 1: Export to GCS as CSV (Recommended)
EXPORT DATA OPTIONS(
  uri='gs://{{your-bucket}}/{{output-path}}/*.csv',
  format='CSV',
  overwrite=true,
  header=true,
  field_delimiter=';'  -- Adjust based on TPT TextDelimiter
) AS
{self.format_export_query_for_bigquery(export_query, variables, dataset_name)};

-- OPTION 2: Create a table for the export data
-- CREATE OR REPLACE TABLE `{self.project_id}.{dataset_name}.{job_name}_export` AS
-- {self.format_export_query_for_bigquery(export_query, variables, dataset_name)};

"""
        
        # Process each step - extract only DML statements
        for idx, step in enumerate(steps, 1):
            if not step.get('operations'):
                continue
                
            script += f"""-- ============================================================================
-- STEP {idx}: {step['step_name']}
-- ============================================================================

"""
            
            # Process operations in this step
            for op_idx, operation in enumerate(step.get('operations', []), 1):
                stmt_type = operation['type']
                original_stmt = operation['statement']
                
                # For data loading INSERT statements, provide instructions
                if stmt_type == 'INSERT' and step.get('has_data_flow'):
                    script += f"""-- Data Loading Operation
-- Target: Table with {len(self.extract_columns_from_insert(original_stmt))} columns
--
-- OPTION 1: Use LOAD DATA (for one-time or scheduled loads)
-- LOAD DATA INTO `{self.project_id}.{dataset_name}.target_table`
-- FROM FILES (
--   format = 'CSV',
--   field_delimiter = '~',
--   skip_leading_rows = 1,
--   uris = ['gs://{{bucket}}/{{path}}/part-*']
-- );
--
-- OPTION 2: Create external table first (see *_external_tables_setup.sql)
-- Then: INSERT INTO target_table SELECT * FROM external_table;

"""
                else:
                    # Convert the statement to BigQuery
                    converted_stmt = self.convert_statement_to_bigquery(
                        original_stmt, 
                        variables, 
                        dataset_name,
                        job_type
                    )
                    
                    script += f"-- Operation {op_idx}: {stmt_type}\n"
                    script += f"{converted_stmt}\n\n"
        
        script += """-- ============================================================================
-- EXECUTION NOTES:
-- ============================================================================
-- 1. Review all SQL statements above
-- 2. Update GCS paths and bucket names
-- 3. Create required datasets and tables
-- 4. Execute statements in order
-- 5. For IMPORT jobs: Setup external tables first (see *_external_tables_setup.sql)
-- ============================================================================
"""
        
        return script
    
    def extract_columns_from_insert(self, insert_stmt: str) -> List[str]:
        """Extract column names from INSERT statement"""
        columns_match = re.search(r'\((.*?)\)', insert_stmt, re.DOTALL)
        if columns_match:
            col_text = columns_match.group(1)
            columns = [c.strip().lstrip(':') for c in col_text.split(',') if c.strip() and c.strip() not in ('NULL', 'null')]
            return columns
        return []
    
    def format_export_query_for_bigquery(self, query: str, variables: List[str], dataset_name: str) -> str:
        """Format the export query for BigQuery, handling variable substitution"""
        # Convert the SQL
        converted_query = self.convert_teradata_sql_to_bigquery(query, is_export=True)
        
        # Replace database references with dataset
        converted_query = re.sub(
            r'\b(DWHCL|DWHCL_TPT)\.',
            f'{self.project_id}.{dataset_name}.',
            converted_query,
            flags=re.IGNORECASE
        )
        
        # Handle variable concatenation in the query
        # Replace ||@variable|| patterns with FORMAT() function
        if '||@' in query or '@' in query:
            converted_query = "-- NOTE: Query contains variables - use FORMAT() or EXECUTE IMMEDIATE\n  -- " + converted_query
            converted_query += "\n  -- Example: FORMAT(query_string, param1, param2, ...)"
        
        # Format for readability
        lines = converted_query.split('\n')
        formatted = '\n  '.join(lines)
        
        return formatted
    
    def convert_statement_to_bigquery(self, statement: str, variables: List[str], 
                                     dataset_name: str, job_type: JobType) -> str:
        """Convert individual SQL statement to BigQuery syntax"""
        stmt_upper = statement.upper().strip()
        
        # First apply general SQL conversions
        statement = self.convert_teradata_sql_to_bigquery(statement, job_type == JobType.EXPORT)
        
        # Handle DELETE statements
        if stmt_upper.startswith('DELETE'):
            return self.convert_delete_statement(statement, variables, dataset_name)
        
        # Handle DROP statements
        elif stmt_upper.startswith('DROP'):
            return self.convert_drop_statement(statement, variables, dataset_name)
        
        # Handle INSERT statements
        elif stmt_upper.startswith('INSERT'):
            return self.convert_insert_statement(statement, variables, dataset_name)
        
        # Handle SELECT statements (for exports)
        elif stmt_upper.startswith('SELECT'):
            return f"-- TODO: Convert SELECT for export\n    -- {statement[:200]}..."
        
        return f"-- TODO: Convert statement\n    -- {statement[:200]}..."
    
    def convert_delete_statement(self, statement: str, variables: List[str], dataset_name: str) -> str:
        """Convert DELETE statement"""
        # Extract table name
        table_match = re.search(r'DELETE\s+FROM\s+([\w.]+)', statement, re.IGNORECASE)
        if not table_match:
            return f"-- ERROR: Could not parse DELETE statement\n    -- {statement[:100]}"
        
        table_name = table_match.group(1)
        
        # Check for WHERE clause
        where_match = re.search(r'WHERE\s+(.+?)(?:;|$)', statement, re.IGNORECASE | re.DOTALL)
        where_clause = where_match.group(1).strip() if where_match else "TRUE"
        
        # Handle variable references in table name
        if '@' in statement or '||' in statement:
            # Dynamic SQL needed
            table_parts = table_name.split('.')
            if len(table_parts) > 1:
                # database.table format
                return f"""EXECUTE IMMEDIATE FORMAT(
      'DELETE FROM `%s.{table_parts[1]}` WHERE {where_clause}',
      {variables[0] if variables else 'workingDatabase'}
    );"""
            else:
                return f"""EXECUTE IMMEDIATE FORMAT(
      'DELETE FROM `%s.{table_name}` WHERE {where_clause}',
      {variables[0] if variables else 'workingDatabase'}
    );"""
        else:
            # Static table name - convert to BigQuery format
            # Replace Teradata database names
            converted_table = table_name
            converted_table = re.sub(r'^DWHCL_TPT\.', f'{self.project_id}.{dataset_name}.', converted_table, flags=re.IGNORECASE)
            converted_table = re.sub(r'^DWHCL\.', f'{self.project_id}.{dataset_name}.', converted_table, flags=re.IGNORECASE)
            
            # Ensure table name is properly quoted
            if not converted_table.startswith('`'):
                converted_table = f'`{converted_table}`'
            
            # Convert WHERE clause table references too
            converted_where = where_clause
            converted_where = re.sub(r'\bDWHCL_TPT\.', f'{self.project_id}.{dataset_name}.', converted_where, flags=re.IGNORECASE)
            converted_where = re.sub(r'\bDWHCL\.', f'{self.project_id}.{dataset_name}.', converted_where, flags=re.IGNORECASE)
            # Add backticks to table references in WHERE clause
            converted_where = re.sub(r'FROM\s+([a-zA-Z0-9_.]+)', r'FROM `\1`', converted_where)
            
            return f"DELETE FROM {converted_table} WHERE {converted_where};"
    
    def convert_drop_statement(self, statement: str, variables: List[str], dataset_name: str) -> str:
        """Convert DROP statement"""
        # Extract table name
        table_match = re.search(r'DROP\s+TABLE\s+([\w.]+)', statement, re.IGNORECASE)
        if not table_match:
            return f"-- ERROR: Could not parse DROP statement\n    -- {statement[:100]}"
        
        table_name = table_match.group(1)
        
        # Handle variable references
        if '@' in statement or '||' in statement:
            table_parts = table_name.split('.')
            if len(table_parts) > 1:
                return f"""EXECUTE IMMEDIATE FORMAT(
      'DROP TABLE IF EXISTS `%s.{table_parts[1]}`',
      {variables[0] if variables else 'workingDatabase'}
    );"""
            else:
                return f"""EXECUTE IMMEDIATE FORMAT(
      'DROP TABLE IF EXISTS `%s.{table_name}`',
      {variables[0] if variables else 'workingDatabase'}
    );"""
        else:
            # Static table name - replace Teradata database with BigQuery dataset
            table_name = re.sub(r'^[\w_]+\.', '', table_name)
            return f"DROP TABLE IF EXISTS `{self.project_id}.{dataset_name}.{table_name}`;"
    
    def convert_insert_statement(self, statement: str, variables: List[str], dataset_name: str) -> str:
        """Convert INSERT statement"""
        # Extract table name
        table_match = re.search(r'INSERT\s+INTO\s+([\w.]+)', statement, re.IGNORECASE)
        if not table_match:
            return f"-- ERROR: Could not parse INSERT statement\n    -- {statement[:200]}..."
        
        table_name = table_match.group(1)
        
        # Check if it has a SELECT (INSERT-SELECT) or VALUES
        has_select = 'SELECT' in statement.upper()
        has_values = 'VALUES' in statement.upper()
        
        if has_select:
            # INSERT-SELECT statement - convert it properly
            # Replace Teradata database names with BigQuery dataset
            converted_stmt = statement
            converted_stmt = re.sub(
                r'\bDWHCL_TPT\.',
                f'`{self.project_id}.{dataset_name}.',
                converted_stmt,
                flags=re.IGNORECASE
            )
            converted_stmt = re.sub(
                r'\bDWHCL\.',
                f'`{self.project_id}.{dataset_name}.',
                converted_stmt,
                flags=re.IGNORECASE
            )
            
            # Add closing backticks for table names
            converted_stmt = re.sub(
                r'FROM\s+`([^`]+)\.(\w+)(\s)',
                r'FROM `\1.\2`\3',
                converted_stmt,
                flags=re.IGNORECASE
            )
            converted_stmt = re.sub(
                r'JOIN\s+`([^`]+)\.(\w+)(\s)',
                r'JOIN `\1.\2`\3',
                converted_stmt,
                flags=re.IGNORECASE
            )
            converted_stmt = re.sub(
                r'INTO\s+`([^`]+)\.(\w+)(\s)',
                r'INTO `\1.\2`\3',
                converted_stmt,
                flags=re.IGNORECASE
            )
            
            # Format for readability
            lines = converted_stmt.split('\n')
            formatted_lines = []
            for line in lines:
                stripped = line.strip()
                if stripped:
                    formatted_lines.append('    ' + stripped)
            
            return '\n'.join(formatted_lines) + ';'
        
        elif has_values:
            # INSERT with VALUES
            return f"-- TODO: Convert INSERT VALUES statement\n    {statement};"
        
        else:
            # INSERT with column placeholders (:column_name) - data loading
            # Extract column list if present
            columns_match = re.search(r'\((.*?)\)', statement, re.DOTALL)
            columns = []
            if columns_match:
                col_text = columns_match.group(1)
                # Extract column names (removing : prefix)
                columns = re.findall(r':?\s*(\w+)', col_text)
            
            return f"""-- TODO: DATA LOADING STEP - Convert to BigQuery LOAD or INSERT
    -- Target table: {table_name}
    -- Columns: {len(columns)} fields
    -- 
    -- Replace with one of:
    -- OPTION 1: Load from GCS
    -- LOAD DATA INTO `{dataset_name}.{table_name}`
    -- FROM FILES (
    --   format = 'CSV',
    --   field_delimiter = '~',
    --   uris = ['gs://bucket/path/part-*']
    -- );
    --
    -- OPTION 2: Insert from external table
    -- INSERT INTO `{dataset_name}.{table_name}`
    -- SELECT * FROM EXTERNAL_QUERY(...);"""
    
    def generate_external_tables_script(self, external_tables_info: List[Dict], 
                                       dataset_name: str, job_name: str) -> str:
        """Generate a separate script for creating external tables (run once)"""
        
        script = f"""-- ============================================================================
-- External Tables Setup Script
-- ============================================================================
-- Job: {job_name}
-- Dataset: {dataset_name}
-- Generated: {self.get_current_date()}
--
-- IMPORTANT: Run this script ONCE before running the stored procedure
-- This creates external tables that point to your GCS data sources
-- ============================================================================

-- Prerequisites:
-- 1. Upload your data files to Google Cloud Storage
-- 2. Update the GCS URIs below with your actual bucket and path
-- 3. Verify the file format matches your data (delimiter, headers, etc.)

"""
        
        for idx, table_info in enumerate(external_tables_info, 1):
            target_table = table_info['target_table']
            step_name = table_info['step_name']
            ext_table_name = f"ext_{target_table}"
            
            script += f"""
-- ============================================================================
-- External Table {idx}: {ext_table_name}
-- ============================================================================
-- Purpose: Load data for {target_table}
-- Source Step: {step_name}
-- 
-- Update the following before running:
-- - Replace 'your-bucket-name' with your actual GCS bucket
-- - Replace 'path/to/files' with the actual path in your bucket
-- - Adjust format options if needed (delimiter, skip_leading_rows, etc.)

CREATE OR REPLACE EXTERNAL TABLE `{self.project_id}.{dataset_name}.{ext_table_name}`
OPTIONS (
  format = 'CSV',
  field_delimiter = '~',
  skip_leading_rows = 1,
  uris = ['gs://your-bucket-name/path/to/files/part-*']
);

-- Test the external table (optional):
-- SELECT COUNT(*) FROM `{self.project_id}.{dataset_name}.{ext_table_name}`;
-- SELECT * FROM `{self.project_id}.{dataset_name}.{ext_table_name}` LIMIT 10;

"""
        
        script += f"""
-- ============================================================================
-- Verification Queries
-- ============================================================================
-- After creating the external tables, run these to verify:

"""
        
        for table_info in external_tables_info:
            target_table = table_info['target_table']
            ext_table_name = f"ext_{target_table}"
            script += f"""
-- Check {ext_table_name}:
-- SELECT COUNT(*) as row_count, 
--        COUNT(DISTINCT *) as distinct_rows
-- FROM `{self.project_id}.{dataset_name}.{ext_table_name}`;
"""
        
        script += """
-- ============================================================================
-- Next Steps:
-- ============================================================================
-- 1. Verify all external tables are created successfully
-- 2. Check row counts match your expectations
-- 3. Now you can run the stored procedure which will load data from these
--    external tables into the target tables
-- ============================================================================
"""
        
        return script
    
    def get_current_date(self) -> str:
        """Get current date for metadata"""
        from datetime import datetime
        return datetime.now().strftime('%Y-%m-%d')
    
    def validate_bigquery_sql(self, sql: str, context: str = "") -> Dict[str, any]:
        """Validate SQL using BigQuery dry run"""
        if not self.validate_sql or not self.bq_client:
            return {'valid': None, 'message': 'Validation disabled'}
        
        try:
            # Extract individual statements (split by semicolon outside of strings)
            statements = self.split_sql_statements(sql)
            
            validation_results = {
                'valid': True,
                'total_statements': len(statements),
                'validated': 0,
                'skipped': 0,
                'warnings': [],
                'errors': []
            }
            
            for idx, stmt in enumerate(statements, 1):
                stmt = stmt.strip()
                if not stmt or stmt.startswith('--'):
                    validation_results['skipped'] += 1
                    continue
                
                # Skip certain statements that can't be dry-run validated
                skip_keywords = ['CREATE OR REPLACE PROCEDURE', 'CREATE PROCEDURE', 
                                'BEGIN', 'END;', 'END', 'END IF', 'DECLARE', 'CALL', 
                                'EXECUTE IMMEDIATE', 'EXCEPTION', 'LOAD DATA', 'EXPORT DATA', 
                                'SET ', 'GET DIAGNOSTICS', 'IF ', 'ELSE', 'ELSEIF',
                                'WHILE', 'LOOP', 'RAISE', 'RETURN', 'THEN']
                
                # Check if statement should be skipped
                stmt_upper_start = stmt.upper()[:50]  # Check first 50 chars
                should_skip = any(stmt_upper_start.startswith(kw) for kw in skip_keywords)
                
                # Also skip if it's just a procedural keyword alone
                if stmt.upper().strip() in ['BEGIN', 'END', 'END IF', 'RAISE', 'THEN', 'ELSE']:
                    should_skip = True
                
                if should_skip:
                    validation_results['skipped'] += 1
                    continue
                
                # Validate using dry run
                try:
                    job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
                    self.bq_client.query(stmt, job_config=job_config)
                    validation_results['validated'] += 1
                    
                except Exception as e:
                    error_str = str(e).lower()
                    
                    # Categorize errors
                    if 'not found' in error_str or 'does not exist' in error_str or '404' in error_str:
                        # Table/dataset not found - this is expected, just a warning
                        validation_results['warnings'].append({
                            'statement_num': idx,
                            'statement_preview': stmt[:100] + ('...' if len(stmt) > 100 else ''),
                            'warning': 'Table/dataset not found (expected if not created yet)'
                        })
                    elif 'authentication' in error_str or 'credentials' in error_str or '401' in error_str:
                        # Auth error - stop validation
                        validation_results['valid'] = False
                        validation_results['errors'].append({
                            'statement_num': idx,
                            'error': 'Authentication error - validation stopped'
                        })
                        break
                    else:
                        # Real syntax error
                        validation_results['valid'] = False
                        validation_results['errors'].append({
                            'statement_num': idx,
                            'statement_preview': stmt[:100] + ('...' if len(stmt) > 100 else ''),
                            'error': str(e).split('\n')[0][:200]  # First line of error
                        })
            
            return validation_results
            
        except Exception as e:
            return {
                'valid': False,
                'error': f"Validation failed: {str(e)}"
            }
    
    def split_sql_statements(self, sql: str) -> List[str]:
        """Split SQL into individual statements, handling strings correctly"""
        statements = []
        current = []
        in_string = False
        escape_next = False
        
        for char in sql:
            if escape_next:
                current.append(char)
                escape_next = False
                continue
            
            if char == '\\':
                escape_next = True
                current.append(char)
                continue
            
            if char == "'" and not in_string:
                in_string = True
                current.append(char)
            elif char == "'" and in_string:
                in_string = False
                current.append(char)
            elif char == ';' and not in_string:
                stmt = ''.join(current).strip()
                if stmt:
                    statements.append(stmt)
                current = []
            else:
                current.append(char)
        
        # Add final statement if exists
        if current:
            stmt = ''.join(current).strip()
            if stmt:
                statements.append(stmt)
        
        return statements
    
    # ========================================================================
    # BTEQ CONVERSION METHODS
    # ========================================================================
    
    def convert_bteq_file(self, bteq_file_path: str, output_folder: str, 
                         dataset_name: str = None) -> Tuple[str, str, Dict]:
        """Convert a single BTEQ file to BigQuery SQL script"""
        try:
            # Print file header with visual block
            print("\n" + "█" * 80)
            print("█" + " " * 78 + "█")
            print("█  " + f"PROCESSING BTEQ: {bteq_file_path}".ljust(76) + "█")
            print("█" + " " * 78 + "█")
            print("█" * 80)
            
            # Read BTEQ file
            content = self.read_tpt_file(bteq_file_path)  # Reuse the same read method
            print(f"✓ Read file: {len(content)} characters")
            
            # Parse BTEQ content
            sql_blocks = self.parse_bteq_file(content)
            print(f"✓ Found {len(sql_blocks)} SQL block(s)")
            
            # Auto-detect dataset name
            if dataset_name is None:
                dataset_name = self.extract_dataset_name(content) or 'default_dataset'
                print(f"✓ Dataset (auto-detected): {dataset_name}")
            
            # Generate BigQuery script
            print("\n" + "-" * 80)
            print("GENERATING BIGQUERY SCRIPT...")
            print("-" * 80)
            
            bq_script = self.generate_bteq_bigquery_script(
                sql_blocks=sql_blocks,
                dataset_name=dataset_name,
                original_file=bteq_file_path
            )
            
            print(f"✓ Generated script: {len(bq_script)} characters")
            
            # Save output
            input_filename = Path(bteq_file_path).stem
            output_filename = f"{input_filename}_bq_script.sql"
            output_path = f"{output_folder}/{output_filename}"
            
            output_blob = self.bucket.blob(output_path)
            output_blob.upload_from_string(bq_script)
            
            print(f"✓ Saved BigQuery script to: {output_path}")
            
            # Validate SQL if enabled
            if self.validate_sql:
                print("\n" + "-" * 80)
                print("VALIDATING SQL...")
                print("-" * 80)
                
                validation_result = self.validate_bigquery_sql(bq_script, f"BTEQ: {Path(bteq_file_path).stem}")
                
                if validation_result.get('valid') is True:
                    print(f"✓ SQL Validation PASSED")
                    print(f"  Validated: {validation_result['validated']} statements")
                    if validation_result.get('warnings'):
                        print(f"  Warnings: {len(validation_result['warnings'])} (tables not found - expected)")
                elif validation_result.get('valid') is False:
                    print(f"⚠ SQL Validation FAILED")
                    print(f"  Syntax Errors: {len(validation_result.get('errors', []))}")
                    for err in validation_result.get('errors', [])[:3]:
                        if 'statement_preview' in err:
                            print(f"  [{err['statement_num']}] {err.get('statement_preview', '')[:100]}")
                        print(f"      Error: {err['error'][:150]}")
            
            # Metadata
            metadata = {
                'file_type': 'bteq',
                'sql_blocks': len(sql_blocks),
                'has_error_handling': any(block.get('error_handling') for block in sql_blocks),
                'validation': validation_result if self.validate_sql else None
            }
            
            print("\n" + "█" * 80)
            print("█" + " " * 78 + "█")
            print("█  " + f"✓ SUCCESSFULLY CONVERTED: {bteq_file_path}".ljust(76) + "█")
            print("█" + " " * 78 + "█")
            print("█" * 80 + "\n")
            
            return output_path, dataset_name, metadata
            
        except Exception as e:
            print("\n" + "█" * 80)
            print("█" + " " * 78 + "█")
            print("█  " + f"✗ FAILED: {bteq_file_path}".ljust(76) + "█")
            print("█  " + f"Error: {str(e)[:70]}".ljust(76) + "█")
            print("█" + " " * 78 + "█")
            print("█" * 80 + "\n")
            logger.error(f"Error converting {bteq_file_path}: {str(e)}", exc_info=True)
            raise
    
    def parse_bteq_file(self, content: str) -> List[Dict]:
        """Parse BTEQ file and extract SQL blocks with metadata"""
        sql_blocks = []
        
        # Remove comments
        content_no_comments = re.sub(r'/\*.*?\*/', '', content, flags=re.DOTALL)
        
        # Split by BTEQ commands and extract SQL statements
        lines = content_no_comments.split('\n')
        current_sql = []
        current_phase = ""
        error_label = None
        
        for line in lines:
            line_stripped = line.strip()
            
            # Extract phase comments from original content
            phase_match = re.search(r'/\*<phase>.*?^\s*\*\s*(.+?)$.*?</phase>', 
                                   content, re.MULTILINE | re.DOTALL)
            if phase_match and not current_phase:
                current_phase = phase_match.group(1).strip()
            
            # Check for BTEQ commands
            if line_stripped.startswith('.'):
                # Save current SQL block if exists
                if current_sql:
                    sql_text = '\n'.join(current_sql).strip()
                    if sql_text and not sql_text.startswith('.'):
                        sql_blocks.append({
                            'sql': sql_text,
                            'phase': current_phase,
                            'error_handling': error_label is not None,
                            'error_label': error_label
                        })
                    current_sql = []
                    error_label = None
                
                # Parse BTEQ command
                if '.IF ERRORCODE' in line_stripped or '.IF ERRORLEVEL' in line_stripped:
                    goto_match = re.search(r'\.GOTO\s+(\w+)', line_stripped)
                    if goto_match:
                        error_label = goto_match.group(1)
                elif '.LABEL' in line_stripped:
                    pass  # Labels will be handled as procedure exit points
                elif '.QUIT' in line_stripped:
                    pass  # Quit commands will be converted to returns
            else:
                # Regular SQL line
                if line_stripped and not line_stripped.startswith('--'):
                    current_sql.append(line)
        
        # Add final SQL block
        if current_sql:
            sql_text = '\n'.join(current_sql).strip()
            if sql_text:
                sql_blocks.append({
                    'sql': sql_text,
                    'phase': current_phase,
                    'error_handling': error_label is not None,
                    'error_label': error_label
                })
        
        return sql_blocks
    
    def convert_bteq_sql_to_bigquery(self, sql: str, dataset_name: str) -> str:
        """Convert BTEQ/Teradata SQL to BigQuery SQL"""
        
        # Apply existing Teradata conversions
        sql = self.convert_teradata_sql_to_bigquery(sql, is_export=False)
        
        # Additional BTEQ-specific conversions
        
        # ADD_MONTHS(date, n) → DATE_ADD(date, INTERVAL n MONTH) or DATE_SUB
        def replace_add_months(match):
            date_expr = match.group(1)
            months = match.group(2).strip()
            if months.startswith('-'):
                months_num = months[1:]
                return f"DATE_SUB({date_expr}, INTERVAL {months_num} MONTH)"
            else:
                return f"DATE_ADD({date_expr}, INTERVAL {months} MONTH)"
        
        sql = re.sub(
            r'ADD_MONTHS\s*\(\s*([^,]+?)\s*,\s*([^)]+?)\s*\)',
            replace_add_months,
            sql,
            flags=re.IGNORECASE
        )
        
        # CURRENT_DATE is the same in both
        
        # Replace database references
        sql = re.sub(r'\bDWHCL_TPT\.', f'{self.project_id}.{dataset_name}.', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bDWHCL\.', f'{self.project_id}.{dataset_name}.', sql, flags=re.IGNORECASE)
        
        # Remove COLLECT STATISTICS (not needed in BigQuery)
        sql = re.sub(r'COLLECT\s+STATISTICS.*?;', '-- COLLECT STATISTICS not needed in BigQuery', 
                    sql, flags=re.IGNORECASE | re.DOTALL)
        
        return sql
    
    def generate_bteq_bigquery_script(self, sql_blocks: List[Dict], 
                                     dataset_name: str, original_file: str) -> str:
        """Generate BigQuery script from BTEQ SQL blocks"""
        
        script = f"""-- ============================================================================
-- Converted from Teradata BTEQ to BigQuery
-- ============================================================================
-- Original file: {original_file}
-- Conversion date: {self.get_current_date()}
--
-- NOTE: This is an automated conversion. Please review and test thoroughly.
-- BTEQ control flow (.IF, .GOTO, .LABEL) has been converted to exception handling
-- ============================================================================

-- Create stored procedure for transactional execution
CREATE OR REPLACE PROCEDURE `{self.project_id}.{dataset_name}.{Path(original_file).stem}`()
BEGIN
  DECLARE exit_code INT64 DEFAULT 0;
  
"""
        
        # Generate SQL blocks
        for idx, block in enumerate(sql_blocks, 1):
            phase = block.get('phase', f'Step {idx}')
            sql = block['sql']
            has_error_handling = block.get('error_handling', False)
            
            script += f"""  -- ========================================
  -- Phase: {phase}
  -- ========================================
  BEGIN
"""
            
            # Convert the SQL
            converted_sql = self.convert_bteq_sql_to_bigquery(sql, dataset_name)
            
            # Indent the SQL
            for line in converted_sql.split('\n'):
                if line.strip():
                    script += f"    {line}\n"
            
            # Add error handling if original had it
            if has_error_handling:
                script += f"""  EXCEPTION WHEN ERROR THEN
    -- Error occurred, set exit code and continue to cleanup
    SET exit_code = 12;
    -- Note: Original BTEQ jumped to {block.get('error_label', 'ERROR_LABEL')}
  END;

"""
            else:
                script += f"""  EXCEPTION WHEN ERROR THEN
    -- Unexpected error
    SET exit_code = 12;
    RAISE;
  END;

"""
        
        # Add completion logic
        script += """  -- ========================================
  -- Completion
  -- ========================================
  IF exit_code = 0 THEN
    SELECT 'Script completed successfully' AS status, exit_code AS code;
  ELSE
    SELECT 'Script completed with errors' AS status, exit_code AS code;
  END IF;
  
END;

-- ============================================================================
-- EXECUTION INSTRUCTIONS:
-- ============================================================================
-- To run this procedure:
--   CALL `{project}.{dataset}.{procedure_name}`();
--
-- To run as individual statements (for testing):
--   Execute each block separately and verify results
-- ============================================================================
"""
        
        return script
    
    def convert_all_bteq_files(self, input_folder: str, output_folder: str,
                              dataset_name: str = None):
        """Convert all BTEQ files in the input folder"""
        bteq_files = self.list_bteq_files(input_folder)
        
        results = {
            'success': [],
            'failed': [],
            'dataset_summary': {}
        }
        
        for bteq_file in bteq_files:
            try:
                output_path, detected_dataset, metadata = self.convert_bteq_file(
                    bteq_file, output_folder, dataset_name
                )
                
                results['success'].append({
                    'input': bteq_file,
                    'output': output_path,
                    'dataset': detected_dataset,
                    'metadata': metadata
                })
                
                # Track dataset usage
                if detected_dataset not in results['dataset_summary']:
                    results['dataset_summary'][detected_dataset] = []
                results['dataset_summary'][detected_dataset].append(bteq_file)
                
            except Exception as e:
                results['failed'].append({
                    'input': bteq_file,
                    'error': str(e)
                })
        
        return results
        """Get current date for metadata"""
        from datetime import datetime
        return datetime.now().strftime('%Y-%m-%d')
    
    def convert_tpt_file(self, tpt_file_path: str, output_folder: str, 
                        dataset_name: str = None) -> Tuple[str, str, Dict]:
        """Convert a single TPT file to BigQuery stored procedure"""
        try:
            # Print file header with visual block
            print("\n" + "█" * 80)
            print("█" + " " * 78 + "█")
            print("█  " + f"PROCESSING: {tpt_file_path}".ljust(76) + "█")
            print("█" + " " * 78 + "█")
            print("█" * 80)
            
            # Read TPT file
            content = self.read_tpt_file(tpt_file_path)
            print(f"✓ Read file: {len(content)} characters")
            
            # Identify job type
            job_type = self.identify_job_type(content)
            print(f"✓ Job type: {job_type.value.upper()}")
            
            # Extract components
            job_name = self.extract_job_name(content)
            print(f"✓ Job name: {job_name}")
            
            variables = self.extract_variables(content)
            print(f"✓ Variables: {len(variables)} ({', '.join(variables[:5])}{'...' if len(variables) > 5 else ''})")
            
            schema = self.extract_schema(content)
            print(f"✓ Schema fields: {len(schema)}")
            
            # Extract export query if this is an export job
            export_query = None
            if job_type == JobType.EXPORT:
                export_query = self.extract_export_query(content)
                if export_query:
                    print(f"✓ Extracted EXPORT query: {len(export_query)} characters")
            
            steps = self.extract_all_steps(content)
            print(f"✓ Total steps found: {len(steps)}")
            
            # Auto-detect dataset name if not provided
            if dataset_name is None:
                detected_db = self.extract_dataset_name(content)
                table_prefix = self.extract_table_prefix(content)
                
                if detected_db:
                    dataset_name = detected_db
                    print(f"✓ Dataset (auto-detected from DB): {dataset_name}")
                elif table_prefix:
                    dataset_name = f"{table_prefix}_dataset"
                    print(f"✓ Dataset (auto-detected from prefix): {dataset_name}")
                else:
                    dataset_name = f"{job_name}_dataset"
                    print(f"⚠ Dataset (fallback to job name): {dataset_name}")
            else:
                print(f"✓ Dataset (provided): {dataset_name}")
            
            # Print step details
            print("\n" + "-" * 80)
            print("STEP ANALYSIS:")
            print("-" * 80)
            for idx, step in enumerate(steps, 1):
                print(f"\n  STEP {idx}: {step['step_name']}")
                print(f"  {'─' * 76}")
                print(f"    Operations: {len(step.get('operations', []))}")
                print(f"    Has data flow: {step.get('has_data_flow', False)}")
                
                if step.get('operations'):
                    for op_idx, op in enumerate(step.get('operations', []), 1):
                        stmt_preview = op['statement'][:100].replace('\n', ' ')
                        print(f"    [{op_idx}] {op['type']}: {stmt_preview}{'...' if len(op['statement']) > 100 else ''}")
                else:
                    print(f"    ⚠ No operations extracted")
                
                if step.get('has_data_flow'):
                    print(f"    ℹ Data flow detected: {step.get('select_clause', '')[:60]}...")
            
            # Generate BigQuery procedure
            print("\n" + "-" * 80)
            print("GENERATING BIGQUERY STORED PROCEDURE...")
            print("-" * 80)
            
            # Collect external table info
            external_tables_info = []
            for step in steps:
                if step.get('has_data_flow') and step.get('data_load_insert'):
                    insert_stmt = step['data_load_insert']
                    table_match = re.search(r'INSERT\s+INTO\s+([\w.]+)', insert_stmt, re.IGNORECASE)
                    if table_match:
                        target_table = table_match.group(1)
                        target_table = re.sub(r'^DWHCL_TPT\.', '', target_table, flags=re.IGNORECASE)
                        target_table = re.sub(r'^DWHCL\.', '', target_table, flags=re.IGNORECASE)
                        external_tables_info.append({
                            'target_table': target_table,
                            'step_name': step['step_name']
                        })
            
            bq_procedure = self.generate_bigquery_procedure(
                job_name=job_name,
                job_type=job_type,
                variables=variables,
                steps=steps,
                dataset_name=dataset_name,
                schema=schema,
                export_query=export_query
            )
            
            print(f"✓ Generated stored procedure: {len(bq_procedure)} characters")
            
            # Use input filename for output (not job name)
            input_filename = Path(tpt_file_path).stem
            output_filename = f"{input_filename}_bq_procedure.sql"
            output_path = f"{output_folder}/{output_filename}"
            
            output_blob = self.bucket.blob(output_path)
            output_blob.upload_from_string(bq_procedure)
            
            print(f"✓ Saved stored procedure to: {output_path}")
            
            # Validate SQL if enabled
            if self.validate_sql:
                print("\n" + "-" * 80)
                print("VALIDATING SQL...")
                print("-" * 80)
                
                validation_result = self.validate_bigquery_sql(bq_procedure, f"TPT: {job_name}")
                
                if validation_result.get('valid') is True:
                    print(f"✓ SQL Validation PASSED")
                    print(f"  Validated: {validation_result['validated']} statements")
                    print(f"  Skipped: {validation_result['skipped']} statements (procedural/DDL)")
                    if validation_result.get('warnings'):
                        print(f"  Warnings: {len(validation_result['warnings'])} (tables not found - expected)")
                elif validation_result.get('valid') is False:
                    print(f"⚠ SQL Validation FAILED")
                    print(f"  Validated: {validation_result.get('validated', 0)} statements")
                    print(f"  Syntax Errors: {len(validation_result.get('errors', []))}")
                    for err in validation_result.get('errors', [])[:3]:  # Show first 3 errors
                        if 'statement_preview' in err:
                            print(f"  [{err['statement_num']}] {err['statement_preview']}")
                        print(f"      Error: {err['error'][:150]}")
                    if len(validation_result.get('errors', [])) > 3:
                        print(f"  ... and {len(validation_result['errors']) - 3} more errors")
                    if validation_result.get('warnings'):
                        print(f"  Info: {len(validation_result['warnings'])} warnings (tables not found)")
                else:
                    print(f"ℹ SQL Validation skipped")
            
            # Generate external tables setup script if needed
            if external_tables_info:
                ext_tables_script = self.generate_external_tables_script(
                    external_tables_info,
                    dataset_name,
                    job_name
                )
                ext_tables_filename = f"{input_filename}_external_tables_setup.sql"
                ext_tables_path = f"{output_folder}/{ext_tables_filename}"
                
                ext_tables_blob = self.bucket.blob(ext_tables_path)
                ext_tables_blob.upload_from_string(ext_tables_script)
                
                print(f"✓ Saved external tables setup to: {ext_tables_path}")
            
            # Return metadata
            metadata = {
                'job_type': job_type.value,
                'variables': variables,
                'steps': len(steps),
                'schema_fields': len(schema),
                'has_export_query': export_query is not None,
                'has_external_tables': len(external_tables_info) > 0,
                'validation': validation_result if self.validate_sql else None
            }
            
            print("\n" + "█" * 80)
            print("█" + " " * 78 + "█")
            print("█  " + f"✓ SUCCESSFULLY CONVERTED: {tpt_file_path}".ljust(76) + "█")
            print("█" + " " * 78 + "█")
            print("█" * 80 + "\n")
            
            return output_path, dataset_name, metadata
            
        except Exception as e:
            print("\n" + "█" * 80)
            print("█" + " " * 78 + "█")
            print("█  " + f"✗ FAILED: {tpt_file_path}".ljust(76) + "█")
            print("█  " + f"Error: {str(e)[:70]}".ljust(76) + "█")
            print("█" + " " * 78 + "█")
            print("█" * 80 + "\n")
            logger.error(f"Error converting {tpt_file_path}: {str(e)}", exc_info=True)
            raise
    
    def convert_all_tpt_files(self, input_folder: str, output_folder: str, 
                             dataset_name: str = None, 
                             dataset_mapping: Dict[str, str] = None):
        """Convert all TPT files in the input folder"""
        tpt_files = self.list_tpt_files(input_folder)
        
        results = {
            'success': [],
            'failed': [],
            'dataset_summary': {},
            'job_types': {'import': 0, 'export': 0, 'transform': 0, 'unknown': 0}
        }
        
        for tpt_file in tpt_files:
            try:
                # Check if there's a specific mapping for this file
                file_dataset = dataset_name
                
                if dataset_mapping and not file_dataset:
                    content = self.read_tpt_file(tpt_file)
                    source_db = self.extract_dataset_name(content)
                    if source_db and source_db in dataset_mapping:
                        file_dataset = dataset_mapping[source_db]
                        logger.info(f"Using mapped dataset: {source_db} -> {file_dataset}")
                
                output_path, detected_dataset, metadata = self.convert_tpt_file(
                    tpt_file, output_folder, file_dataset
                )
                
                results['success'].append({
                    'input': tpt_file,
                    'output': output_path,
                    'dataset': detected_dataset,
                    'metadata': metadata
                })
                
                # Track statistics
                if detected_dataset not in results['dataset_summary']:
                    results['dataset_summary'][detected_dataset] = []
                results['dataset_summary'][detected_dataset].append(tpt_file)
                
                results['job_types'][metadata['job_type']] += 1
                
            except Exception as e:
                results['failed'].append({
                    'input': tpt_file,
                    'error': str(e)
                })
        
        # Generate summary report
        self.generate_summary_report(results, output_folder)
        
        return results
    
    def generate_combined_summary_report(self, combined_results: Dict, output_folder: str):
        """Generate combined summary report for TPT and BTEQ conversions"""
        tpt_results = combined_results['tpt']
        bteq_results = combined_results['bteq']
        
        total_success = len(tpt_results['success']) + len(bteq_results['success'])
        total_failed = len(tpt_results['failed']) + len(bteq_results['failed'])
        
        report = f"""Teradata to BigQuery Conversion Summary
==========================================
Date: {self.get_current_date()}

OVERALL STATISTICS:
------------------
Total Files Processed: {total_success + total_failed}
Successful Conversions: {total_success}
Failed Conversions: {total_failed}

TPT FILES:
----------
Total TPT Files: {len(tpt_results['success']) + len(tpt_results['failed'])}
Successful: {len(tpt_results['success'])}
Failed: {len(tpt_results['failed'])}

Job Type Breakdown:
  IMPORT jobs: {tpt_results.get('job_types', {}).get('import', 0)}
  EXPORT jobs: {tpt_results.get('job_types', {}).get('export', 0)}
  TRANSFORM jobs: {tpt_results.get('job_types', {}).get('transform', 0)}
  UNKNOWN jobs: {tpt_results.get('job_types', {}).get('unknown', 0)}

BTEQ FILES:
-----------
Total BTEQ Files: {len(bteq_results['success']) + len(bteq_results['failed'])}
Successful: {len(bteq_results['success'])}
Failed: {len(bteq_results['failed'])}

DATASETS SUMMARY:
-----------------
"""
        
        # Combine datasets from both TPT and BTEQ
        all_datasets = {}
        for dataset, files in tpt_results.get('dataset_summary', {}).items():
            all_datasets[dataset] = {'tpt': files, 'bteq': []}
        for dataset, files in bteq_results.get('dataset_summary', {}).items():
            if dataset in all_datasets:
                all_datasets[dataset]['bteq'] = files
            else:
                all_datasets[dataset] = {'tpt': [], 'bteq': files}
        
        for dataset, files in sorted(all_datasets.items()):
            tpt_count = len(files['tpt'])
            bteq_count = len(files['bteq'])
            report += f"\nDataset: {dataset} (TPT: {tpt_count}, BTEQ: {bteq_count})\n"
            if files['tpt']:
                report += "  TPT Files:\n"
                for f in files['tpt']:
                    report += f"    - {f.split('/')[-1]}\n"
            if files['bteq']:
                report += "  BTEQ Files:\n"
                for f in files['bteq']:
                    report += f"    - {f.split('/')[-1]}\n"
        
        report += "\n\nGENERATED ARTIFACTS (TPT):\n"
        report += "--------------------------\n"
        
        for item in tpt_results['success']:
            file_base = item['input'].split('/')[-1].replace('.tpt', '')
            report += f"\n✓ {item['input']}\n"
            report += f"  Type: {item['metadata']['job_type']}\n"
            if item['metadata'].get('validation'):
                val = item['metadata']['validation']
                if val.get('valid') is True:
                    report += f"  Validation: ✓ PASSED ({val['validated']} statements validated)\n"
                elif val.get('valid') is False:
                    report += f"  Validation: ✗ FAILED ({len(val.get('errors', []))} errors)\n"
            report += f"  Artifacts:\n"
            report += f"    • {file_base}_bq_procedure.sql\n"
            if item['metadata'].get('has_external_tables'):
                report += f"    • {file_base}_external_tables_setup.sql\n"
        
        report += "\n\nGENERATED ARTIFACTS (BTEQ):\n"
        report += "---------------------------\n"
        
        for item in bteq_results['success']:
            file_base = item['input'].split('/')[-1].replace('.bteq', '')
            report += f"\n✓ {item['input']}\n"
            report += f"  SQL Blocks: {item['metadata']['sql_blocks']}\n"
            if item['metadata'].get('validation'):
                val = item['metadata']['validation']
                if val.get('valid') is True:
                    report += f"  Validation: ✓ PASSED ({val['validated']} statements validated)\n"
                elif val.get('valid') is False:
                    report += f"  Validation: ✗ FAILED ({len(val.get('errors', []))} errors)\n"
            report += f"  Artifacts:\n"
            report += f"    • {file_base}_bq_script.sql\n"
        
        if total_failed > 0:
            report += "\n\nFAILED CONVERSIONS:\n"
            report += "-------------------\n"
            for item in tpt_results['failed']:
                report += f"✗ TPT: {item['input']}\n"
                report += f"  Error: {item['error']}\n\n"
            for item in bteq_results['failed']:
                report += f"✗ BTEQ: {item['input']}\n"
                report += f"  Error: {item['error']}\n\n"
        
        report += f"""
DATASET CREATION COMMANDS:
--------------------------
"""
        
        if all_datasets:
            for dataset in sorted(all_datasets.keys()):
                report += f"bq mk --dataset {self.project_id}:{dataset}\n"
        
        report += """

SQL VALIDATION:
---------------
"""
        if self.validate_sql:
            report += """SQL validation was ENABLED during conversion.
- Each generated SQL file was validated using BigQuery API dry run
- Validation checks syntax and semantic correctness
- Note: Some procedural statements (BEGIN/END/DECLARE) cannot be validated
- Review validation results above for each file

"""
        else:
            report += """SQL validation was DISABLED during conversion.
- Set VALIDATE_SQL=True in the script to enable validation
- Validation uses BigQuery API to check SQL syntax without execution
- Recommended for production migrations

"""
        
        report += """
DEPLOYMENT WORKFLOW:
====================

FOR TPT FILES:
--------------
1. Create BigQuery Dataset (if not exists)
2. Create Target Tables
3. Setup External Tables (run *_external_tables_setup.sql ONCE)
4. Deploy Stored Procedure (*_bq_procedure.sql)
5. Execute: CALL `project.dataset.procedure_name`(...);

FOR BTEQ FILES:
---------------
1. Create BigQuery Dataset (if not exists)
2. Create Target Tables
3. Deploy Stored Procedure (*_bq_script.sql)
4. Execute: CALL `project.dataset.procedure_name`();
   OR run individual SQL statements for testing

KEY DIFFERENCES:
- TPT files → Stored procedures with parameters
- BTEQ files → Stored procedures with transaction handling
- BTEQ error handling (.IF/.GOTO) → Exception handling (BEGIN/EXCEPTION/END)
- COLLECT STATISTICS → Removed (auto-managed in BigQuery)

BTEQ-SPECIFIC CONVERSIONS:
--------------------------
- .IF ERRORCODE → EXCEPTION WHEN ERROR
- .GOTO labels → Converted to exit codes
- .QUIT n → Procedure exit with status
- ADD_MONTHS(date, n) → DATE_ADD/DATE_SUB
- COLLECT STATISTICS → Commented out

CRITICAL NEXT STEPS:
--------------------
1. Review all generated SQL files
2. Verify data type conversions
3. Test with sample data
4. Configure GCS paths for external tables
5. Create required datasets and tables
6. Deploy and test stored procedures

KNOWN LIMITATIONS:
------------------
- Complex Teradata functions may need manual review
- BTEQ macros (.RUN, .EXPORT) not supported
- Multi-statement BTEQ scripts may need adjustment
- Character set conversions may need verification
"""
        
        # Upload report
        report_path = f"{output_folder}/conversion_summary.txt"
        report_blob = self.bucket.blob(report_path)
        report_blob.upload_from_string(report)
        
        logger.info(f"Combined summary report generated: {report_path}")
        print(f"\n✓ Summary report saved to: {report_path}")
    
    def generate_summary_report(self, results: Dict, output_folder: str):
        """Generate a summary report of the conversion"""
        report = f"""TPT to BigQuery Conversion Summary
=====================================
Date: {self.get_current_date()}

Total Files Processed: {len(results['success']) + len(results['failed'])}
Successful Conversions: {len(results['success'])}
Failed Conversions: {len(results['failed'])}

Job Type Breakdown:
-------------------
IMPORT jobs: {results['job_types']['import']}
EXPORT jobs: {results['job_types']['export']}
TRANSFORM jobs: {results['job_types']['transform']}
UNKNOWN jobs: {results['job_types']['unknown']}

Dataset Summary:
----------------
"""
        
        if results.get('dataset_summary'):
            for dataset, files in sorted(results['dataset_summary'].items()):
                report += f"\nDataset: {dataset} ({len(files)} files)\n"
                for file in files:
                    report += f"  - {file.split('/')[-1]}\n"
        
        report += "\n\nGenerated Artifacts:\n"
        report += "--------------------\n"
        
        for item in results['success']:
            file_base = item['input'].split('/')[-1].replace('.tpt', '')
            report += f"\n✓ {item['input']}\n"
            report += f"  Dataset: {item['dataset']}\n"
            report += f"  Type: {item['metadata']['job_type']}\n"
            report += f"  Steps: {item['metadata']['steps']}\n"
            report += f"  Artifacts:\n"
            report += f"    • {file_base}_bq_procedure.sql (Stored Procedure)\n"
            if item['metadata'].get('has_external_tables'):
                report += f"    • {file_base}_external_tables_setup.sql (External Tables - RUN ONCE)\n"
        
        if results['failed']:
            report += "\nFailed Conversions:\n"
            report += "-------------------\n"
            for item in results['failed']:
                report += f"✗ {item['input']}\n"
                report += f"  Error: {item['error']}\n\n"
        
        report += f"""
Dataset Creation Commands:
--------------------------
Before running the stored procedures, create these BigQuery datasets:

"""
        
        if results.get('dataset_summary'):
            for dataset in sorted(results['dataset_summary'].keys()):
                report += f"bq mk --dataset {self.project_id}:{dataset}\n"
        
        report += """

DEPLOYMENT WORKFLOW:
====================

For each converted TPT file, follow these steps in order:

1. **Create BigQuery Dataset** (if not exists)
   Run: bq mk --dataset project:dataset_name

2. **Create Target Tables** (if not exists)
   Create the target tables with appropriate schemas in BigQuery

3. **Setup External Tables** (ONE-TIME SETUP)
   - Upload data files to Google Cloud Storage
   - Run: *_external_tables_setup.sql
   - This creates external tables pointing to your GCS data
   - Verify: SELECT COUNT(*) FROM external_table;

4. **Deploy Stored Procedure**
   - Run: *_bq_procedure.sql
   - This creates the stored procedure

5. **Execute the Stored Procedure**
   CALL `project.dataset.procedure_name`(param1, param2, ...);

CRITICAL NEXT STEPS:
--------------------

1. **Review Generated SQL Files**
   - Check all TODO comments in the stored procedures
   - Verify data type conversions are correct
   - Test date/timestamp format conversions

2. **Configure GCS Paths**
   - Update bucket names and paths in external tables setup
   - Ensure file formats match (delimiter, skip_leading_rows, etc.)

3. **Handle Data Loading (IMPORT jobs)**
   - Option A: Use LOAD DATA for one-time loads
   - Option B: Use external tables for recurring loads (RECOMMENDED)

4. **Handle Data Export (EXPORT jobs)**
   - Use EXPORT DATA to write to GCS
   - Or use CREATE TABLE AS SELECT for BigQuery tables

5. **Test with Small Datasets First**
   - Run procedures on sample data
   - Verify output matches Teradata results
   - Check for any data quality issues

KNOWN LIMITATIONS:
------------------
- Complex INSERT-SELECT statements may need manual review
- EXPORT SelectStmt with UNION may need adjustments
- Teradata-specific functions may not have direct equivalents
- Query bands are converted to comments
- Character set conversions (UTF8) may need verification
- VOLATILE tables need to be handled as temp tables
"""
        
        # Upload report
        report_path = f"{output_folder}/conversion_summary.txt"
        report_blob = self.bucket.blob(report_path)
        report_blob.upload_from_string(report)
        
        logger.info(f"Summary report generated: {report_path}")
        print(report)


# Usage example in Vertex AI Notebook
def main():
    """Main function to run the conversion"""
    
    # Configuration
    PROJECT_ID = "sunlit-cab-247905"
    BUCKET_NAME = "vm8484source"
    INPUT_FOLDER = "input/"
    OUTPUT_FOLDER = "output2"
    VALIDATE_SQL = True  # Set to True to enable SQL validation via BigQuery API
    
    print("\n" + "█" * 80)
    print("█" + " " * 78 + "█")
    print("█" + "  Teradata to BigQuery Converter".center(78) + "█")
    print("█" + "  (TPT & BTEQ Files)".center(78) + "█")
    print("█" + " " * 78 + "█")
    print("█" * 80 + "\n")
    
    # Authentication check for Vertex AI
    if VALIDATE_SQL:
        print("SQL Validation is ENABLED")
        print("If you see authentication errors, run one of these in a cell:")
        print("  Option 1: !gcloud auth application-default login")
        print("  Option 2 (Colab): from google.colab import auth; auth.authenticate_user()")
        print("  Option 3: Set VALIDATE_SQL=False to skip validation\n")
    
    # Initialize converter
    converter = TPTToBigQueryConverter(
        project_id=PROJECT_ID,
        bucket_name=BUCKET_NAME,
        validate_sql=VALIDATE_SQL  # Enable SQL validation
    )
    
    # Convert TPT files
    print("\n" + "=" * 80)
    print("CONVERTING TPT FILES")
    print("=" * 80)
    
    tpt_results = converter.convert_all_tpt_files(
        input_folder=INPUT_FOLDER,
        output_folder=OUTPUT_FOLDER,
        dataset_name=None  # Auto-detect from each file
    )
    
    # Convert BTEQ files
    print("\n" + "=" * 80)
    print("CONVERTING BTEQ FILES")
    print("=" * 80)
    
    bteq_results = converter.convert_all_bteq_files(
        input_folder=INPUT_FOLDER,
        output_folder=OUTPUT_FOLDER,
        dataset_name=None  # Auto-detect from each file
    )
    
    # Generate combined summary
    combined_results = {
        'tpt': tpt_results,
        'bteq': bteq_results
    }
    
    converter.generate_combined_summary_report(combined_results, OUTPUT_FOLDER)
    
    # Print final summary
    print("\n" + "█" * 80)
    print("█" + " " * 78 + "█")
    print("█" + "  CONVERSION SUMMARY".center(78) + "█")
    print("█" + " " * 78 + "█")
    print("█" * 80)
    
    total_success = len(tpt_results['success']) + len(bteq_results['success'])
    total_failed = len(tpt_results['failed']) + len(bteq_results['failed'])
    
    print(f"\n  Total Files Processed: {total_success + total_failed}")
    print(f"  ✓ Successful: {total_success}")
    print(f"  ✗ Failed: {total_failed}")
    
    print(f"\n  TPT Files:")
    print(f"    ✓ Successful: {len(tpt_results['success'])}")
    print(f"    ✗ Failed: {len(tpt_results['failed'])}")
    if tpt_results.get('job_types'):
        for job_type, count in tpt_results['job_types'].items():
            if count > 0:
                print(f"      • {job_type.upper()}: {count}")
    
    print(f"\n  BTEQ Files:")
    print(f"    ✓ Successful: {len(bteq_results['success'])}")
    print(f"    ✗ Failed: {len(bteq_results['failed'])}")
    
    # Combined datasets
    all_datasets = set()
    all_datasets.update(tpt_results.get('dataset_summary', {}).keys())
    all_datasets.update(bteq_results.get('dataset_summary', {}).keys())
    
    if all_datasets:
        print(f"\n  Datasets Detected: {len(all_datasets)}")
        for dataset in sorted(all_datasets):
            tpt_count = len(tpt_results.get('dataset_summary', {}).get(dataset, []))
            bteq_count = len(bteq_results.get('dataset_summary', {}).get(dataset, []))
            total = tpt_count + bteq_count
            print(f"    • {dataset}: {total} file(s) (TPT: {tpt_count}, BTEQ: {bteq_count})")
    
    if total_failed > 0:
        print(f"\n  Failed Conversions:")
        for item in tpt_results['failed']:
            print(f"    ✗ TPT: {item['input']}")
            print(f"      Error: {item['error'][:100]}")
        for item in bteq_results['failed']:
            print(f"    ✗ BTEQ: {item['input']}")
            print(f"      Error: {item['error'][:100]}")
    
    print("\n" + "█" * 80 + "\n")
    
    print(f"✓ Conversion report saved to: {OUTPUT_FOLDER}/conversion_summary.txt\n")
    
    return combined_results


if __name__ == "__main__":
    main()