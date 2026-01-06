CREATE EXTERNAL TABLE db_example_con.catalog_columns (
  date_loads DATE NOT NULL COMMENT 'Day when this row was ingested [PK]',
  dbs STRING NOT NULL COMMENT 'The db of the table [PK]',
  tables STRING NOT NULL COMMENT 'Table name [PK]',
  columns STRING NOT NULL COMMENT 'Column name [PK]',
  data_types STRING NULL COMMENT 'Data type (INT, STRING, DATE, etc)',
  descriptions STRING NULL COMMENT 'Column description; here we storage the column s COMMENT',
  PRIMARY KEY (date_loads, dbs, tables, columns)
)
PARTITION BY HASH (date_loads, dbs, tables) PARTITIONS 3
 COMMENT 'Catalog with all the columns in our dbs'
STORED AS KUDU
TBLPROPERTIES ('state'='development', 'external.table.purge'='TRUE', 'impala.events.catalogServiceId'='xxxxxxxxxxxx:xxxxxxxxxxxx', 'impala.events.catalogVersion'='xxxxxxx', 'kudu.master_addresses'='xxxxxxxxxx, yyyyyyyyyyy, zzzzzzzzzzzzz', 'operator'='adordoni');

CREATE EXTERNAL TABLE db_example_con.catalog_tables (
  date_loads DATE NOT NULL COMMENT 'Day when this row was ingested [PK]',
  dbs STRING NOT NULL COMMENT 'The db of the table [PK]',
  tables STRING NOT NULL COMMENT 'Table name [PK]',
  table_types STRING NULL COMMENT 'Table type',
  descriptions STRING NULL COMMENT 'Table description; here we storage the table s COMMENT',
  referents STRING NULL COMMENT 'Person who respond for this table',
  authors STRING NULL COMMENT 'Person who created the table',
  author_types STRING NULL COMMENT 'Author type',
  creation_times TIMESTAMP NULL COMMENT 'Time when this table was created',
  last_modification_times TIMESTAMP NULL COMMENT 'Time when this table was last modified',
  operators STRING NULL COMMENT 'Person who made that modification',
  states STRING NULL COMMENT 'Table state; for example, deprecated, development, OK',
  observations STRING NULL COMMENT 'Extra comment',
  PRIMARY KEY (date_loads, dbs, tables)
)
PARTITION BY HASH (date_loads, dbs, tables) PARTITIONS 3
 COMMENT 'Catalog with all the tables in our dbs'
STORED AS KUDU
TBLPROPERTIES ('state'='development', 'external.table.purge'='TRUE', 'impala.events.catalogServiceId'='xxxxxxxxxxxx:xxxxxxxxxxxx', 'impala.events.catalogVersion'='xxxxxxx', 'kudu.master_addresses'='xxxxxxxxxx, yyyyyyyyyyy, zzzzzzzzzzzzz', 'operator'='adordoni');


