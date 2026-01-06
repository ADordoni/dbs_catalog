import os
from datetime import timedelta, datetime
from pathlib import Path
from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup
from airflow.models import Variable

# ------- DAG ambientes -------
dag_id = Path(__file__).stem
dag_route = os.path.dirname(__file__)
queries_route = f'{dag_route}/queries/'
db_name ='db_example'
today = str(datetime.now())[:10]
product=[]

args = {
    'owner': 'db_team',
    'depends_on_past': False,
    'email': [Variable.get("team_mails")],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 4,
    'retry_delay': timedelta(seconds=30),
    'do_xcom_push': True
}

@dag(dag_id=dag_id,
    description='dag to mantain the catalogs of our dbs',
    default_args=args,
    start_date=datetime(2025, 10, 15),
    schedule=f'30 0 * * 1-5', 
    max_active_tasks=4, 
    catchup=False,
    tags=['Catalog'],
    max_active_runs=1)
def my_dag():

    # Provides the names of the tables in a given db
    @task
    def get_tables(db):
        from airflow.providers.jdbc.hooks.jdbc import JdbcHook

        jdbc_hook=JdbcHook(jdbc_conn_id='cloudera', log_sql=False)
        
        tables = jdbc_hook.get_records(f'SHOW TABLES IN {db}; ')
        return [table[0] for table in tables]

    # Gets the metadata of a table
    @task(map_index_template="{{custom_name}}")
    def description(db,tabla):
        from airflow.providers.jdbc.hooks.jdbc import JdbcHook
        from airflow.providers.standard.operators.python import get_current_context
        
        context=get_current_context()
        context["custom_name"] = tabla
        secciones=['columns','tables']
        desglose={'columns': [], 'tables':[]}

        jdbc_hook=JdbcHook(jdbc_conn_id='cloudera', log_sql=False)

        descripcion = jdbc_hook.get_records(f'DESCRIBE FORMATTED {db}.{tabla}; ')
        corte=-1
        for desc in descripcion:
            if desc == ('',None,None):
                corte+=1
                continue
            if corte not in (0,1):
                continue
            desglose[secciones[corte]].append(desc)

        return (db,tabla,desglose)

    # Returns a list with every table and every column and their details
    @task
    def config(*descripciones_todas):
        from datetime import datetime

        lista={'columns':[],'tables':[]}
        mes={'Jan':'01','Feb':'02','Mar':'03','Apr':'04','May':'05','Jun':'06','Jul':'07','Aug':'08','Sep':'09','Oct':'10','Nov':'11','Dec':'12'}

        for descripciones in descripciones_todas:
            for descripcion in descripciones:
                db,tabla,desglose=descripcion[0],descripcion[1],descripcion[2]
                for dc in desglose["columns"]:
                    col_1,col_2,col_3=str(dc[0]),str(dc[1]),str(dc[2])
                    lista['columns'].append((db,tabla,col_1.strip(),col_2.strip(),col_3.strip(),today))

                # DECLARACIONES PARA TABLAS
                tbl_comment,tipo_tabla,autor,tipo_autor,creacion,ult_mod,operador,estado,comienzo='','','','','','','','',False
                for dc in desglose["tables"]:
                    col_1,col_2,col_3=str(dc[0]),str(dc[1]),str(dc[2])
                    # DETALLE
                    comienzo = True if col_1.strip() == 'Table Parameters:' else comienzo

                    autor = col_2.strip() if col_1.strip() == 'Owner:' else autor
                    tipo_autor = col_2.strip() if col_1.strip() == 'OwnerType:' else tipo_autor
                    tipo_tabla = col_2.strip() if col_1.strip() == 'Table Type:' else tipo_tabla
                    operador = col_2.strip() if col_1.strip() == 'operador' else operador
                    estado = col_2.strip() if col_1.strip() == 'estado' else estado
                    if col_1.strip() == 'CreateTime:' and creacion == '':
                        creacion = col_2.strip().split(' ')
                        m = mes[creacion[1]]
                        creacion = f'{creacion[-1]}-{m}-{creacion[2]} {creacion[3]}'
                    if comienzo:
                        tbl_comment = col_3.strip() if col_2.strip() == 'comment' else tbl_comment
                        ult_mod = str(datetime.fromtimestamp(int(col_3.strip()))) if col_2.strip() == 'transient_lastDdlTime' else ult_mod

                lista['tables'].append((db,tabla,tipo_tabla,tbl_comment,'',autor,tipo_autor,creacion,ult_mod,operador,estado,'','',today))
        
        return lista

    # Loads the metadata from every table of each db
    @task
    def load_records(listas):
        from airflow.providers.jdbc.hooks.jdbc import JdbcHook

        jdbc_hook=JdbcHook(jdbc_conn_id='cloudera', log_sql=False)

        for ingesta in ("columns","tables"):
            file=open(f'{queries_route}catalog_{ingesta}.sql','r',encoding='utf-8')
            query=file.read()
            valores=str(listas[ingesta])[1:-1].replace('[\'','(\'').replace('\']','\')')
            query=query+valores
            jdbc_hook.run(query)
    
    # Global tasks
    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end')

    dc=[]
    for layer in ('raw','cur','ref','con'):
        with TaskGroup(group_id=layer) as tg_layer:
            lista_tablas=get_tables(db=f'{db_name}_{layer}')
            descripciones=description.partial(db=f'{db_name}_{layer}').expand(tabla=lista_tablas)
            dc.append(descripciones)
            start >> lista_tablas >> descripciones

    with TaskGroup(group_id='ingesta') as tg_ingest:
        configuracion = config(*dc)
        carga=load_records(configuracion)
        configuracion >> carga

    tg_layer >> tg_ingest >> end

my_dag()