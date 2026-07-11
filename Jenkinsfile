pipeline {
    agent any

    environment {
        MONGO_URI = "mongodb://mongodb:27017"
    }

    stages {

        stage('Checkout') {
            steps {
                checkout scm
            }
        }

        stage('Install dependencies') {
            steps {
                sh '''
                    python3 -m venv venv
                    . venv/bin/activate
                    pip install --upgrade pip
                    pip install -r requirements.txt
                '''
            }
        }

        stage('Run tests') {
            steps {
                sh '''
                    . venv/bin/activate
                    pytest tests/ -v --junitxml=test-results.xml
                '''
            }
            post {
                always {
                    junit 'test-results.xml'
                }
            }
        }

        stage('Validate DAG') {
            steps {
                sh '''
                    . venv/bin/activate
                    python -m py_compile dags/*.py
                '''
            }
        }

        stage('Deploy DAG') {
            steps {
                sh '''
                    CONTAINER=$(docker ps --filter "name=airflow-webserver" --format "{{.Names}}" | head -n1)
                    echo "Conteneur Airflow détecté : $CONTAINER"
                    docker cp dags/ecommerce_sales_pipeline.py $CONTAINER:/opt/airflow/dags/
                '''
            }
        }

        stage('Trigger DAG') {
            steps {
                sh '''
                    CONTAINER=$(docker ps --filter "name=airflow-webserver" --format "{{.Names}}" | head -n1)
                    docker exec $CONTAINER airflow dags trigger ecommerce_sales_pipeline
                '''
            }
        }

        stage('Verify MongoDB') {
            steps {
                sh '''
                    . venv/bin/activate
                    python scripts/check_mongodb.py
                '''
            }
        }
    }

    post {
        success {
            echo 'Pipeline exécuté avec succès : DAG déployé et données vérifiées dans MongoDB.'
        }
        failure {
            echo 'Le pipeline a échoué. Consulter les logs des stages ci-dessus.'
        }
    }
}