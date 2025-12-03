# course_airflow

Repositorio sencillo para instalar y probar **Apache Airflow** de forma rápida, usando un entorno aislado y uno o varios DAGs de ejemplo.

## Requisitos previos

- Python 3.10 (recomendado usar Anaconda/Miniconda)
- `git` instalado
- Acceso a una terminal (Linux, macOS o WSL en Windows)

---

## 1. Clonar el repositorio

```bash
git clone https://github.com/puj-nlp/course_airflow.git
cd course_airflow
```

## 2. Crear entorno con Anaconda (opcional pero recomendado)

```bash
conda create -n airflow_env python=3.10
conda activate airflow_env
```

## 3. Instalar dependencias

```bash
pip install -r requirements.txt
```

## 4. Levantar Airflow en modo standalone

```bash
airflow standalone | grep admin
```

Verás en la salida la contraseña generada para el usuario `admin`.

## 5. Acceder a la interfaz web

- URL: http://localhost:8080  
- Usuario: `admin`  
- Contraseña: la generada en el paso anterior.

## 6. DAGs de ejemplo

Los DAGs se encuentran en:

```
dags/
    example_basic_dag.py
```

Activa el DAG en la interfaz y ejecútalo manualmente para ver los logs.

## 7. Apagar Airflow

Presiona `Ctrl + C` para detener `airflow standalone`.

Si usaste conda:

```bash
conda deactivate
```
## 8. Limpiar entorno (opcional)
export AIRFLOW_HOME=$(pwd)/.airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False


## 9. Recursos adicionales
Probar estos dags adicionales: https://colab.research.google.com/drive/18Wf1sWcoKonUr305Qp7b2_JBoTuHTbo1?usp=sharing

---

Repositorio diseñado como ejercicio introductorio para aprender los conceptos básicos de Airflow.
