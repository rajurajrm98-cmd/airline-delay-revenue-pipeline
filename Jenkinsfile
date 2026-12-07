pipeline {
  agent any
  stages {
    stage('Checkout') {
      steps { echo 'Code fetched from GitHub main branch' }
    }
    stage('Test') {
      steps {
        sh 'test -f airline_pipeline.py && echo "pipeline file found"'
        sh 'grep -q "DELAYED" airline_pipeline.py && echo "delay logic found"'
        sh 'grep -q "quarantine_flights" airline_pipeline.py && echo "quarantine logic found"'
      }
    }
    stage('Deploy') {
      steps { echo 'Deploy notebook to Databricks (production: Databricks CLI)' }
    }
    stage('Run') {
      steps { echo 'Trigger Databricks job (production: Jobs API with token)' }
    }
  }
}
