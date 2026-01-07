CREATE VIEW db_example.vw_dbs_catalog AS (
SELECT
	t.tables,
	c.columns,
	c.data_types,
	CASE
		WHEN c.description = 'None' THEN 'In progress...'
		ELSE c.description
	END AS desc_column,
	t.description desc_table,
	t.author,
	t.creation_times,
	t.last_modification_times,
	t.dependencies,
	t.fuentes
FROM
	db_example_con.catalog_tables t
INNER JOIN db_example_con.catalog_columns c ON
	t.tables = c.tables
	AND t.date_loads = c.date_loads
	AND t.dbs = c.dbs
	AND t.tables = c.tables
WHERE
	t.date_loads = (
	SELECT
		max(date_loads)
	FROM
		db_example_con.catalog_tables)
);