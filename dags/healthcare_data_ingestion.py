"""
HealthStream Data Lakehouse - Healthcare Data Ingestion DAG
HIPAA-compliant healthcare data processing with patient journey analytics
"""

import os
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

# Import custom modules
import sys
sys.path.append('/opt/airflow/scripts')
from data_collectors.ehr_collector import EHRCollector
from data_collectors.medical_device_collector import MedicalDeviceCollector
from data_collectors.lab_results_collector import LabResultsCollector
from data_collectors.insurance_claims_collector import InsuranceClaimsCollector
from utils.delta_lake_client import DeltaLakeClient
from utils.fhir_processor import FHIRProcessor
from utils.hipaa_compliance import HIPAAComplianceChecker
from utils.data_anonymizer import HealthDataAnonymizer

# Configuration
DELTA_LAKE_PATH = Variable.get("DELTA_LAKE_PATH", default_var="s3://healthcare-datalake/")
SPARK_CLUSTER_ID = Variable.get("SPARK_CLUSTER_ID", default_var="cluster-id")
VAULT_ENDPOINT = Variable.get("VAULT_ENDPOINT", default_var="https://vault.healthcare.com")

# DAG Configuration
default_args = {
    'owner': 'healthcare-data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=10),
    'catchup': False,
}

dag = DAG(
    'healthcare_data_ingestion',
    default_args=default_args,
    description='HIPAA-compliant healthcare data ingestion and processing',
    schedule_interval=timedelta(hours=4),  # Run every 4 hours
    max_active_runs=1,
    tags=['healthcare', 'hipaa', 'ehr', 'fhir'],
)

def extract_ehr_data(**context) -> Dict[str, Any]:
    """Extract data from Electronic Health Records systems"""
    collector = EHRCollector()
    anonymizer = HealthDataAnonymizer()
    
    try:
        # Get patient data (last 4 hours)
        patients = collector.get_patient_data(hours_back=4)
        
        # Get encounters (visits, admissions)
        encounters = collector.get_encounters(hours_back=4)
        
        # Get diagnoses
        diagnoses = collector.get_diagnoses(hours_back=4)
        
        # Get medications
        medications = collector.get_medications(hours_back=4)
        
        # Get procedures
        procedures = collector.get_procedures(hours_back=4)
        
        # Anonymize sensitive data
        anonymized_data = {
            'patients': anonymizer.anonymize_patient_data(patients),
            'encounters': anonymizer.anonymize_encounter_data(encounters),
            'diagnoses': anonymizer.anonymize_diagnosis_data(diagnoses),
            'medications': anonymizer.anonymize_medication_data(medications),
            'procedures': anonymizer.anonymize_procedure_data(procedures),
            'extraction_time': datetime.now().isoformat(),
            'source': 'ehr_system'
        }
        
        logging.info(f"Extracted EHR data: {len(patients)} patients, {len(encounters)} encounters")
        return anonymized_data
        
    except Exception as e:
        logging.error(f"Error extracting EHR data: {str(e)}")
        raise

def extract_medical_device_data(**context) -> Dict[str, Any]:
    """Extract data from medical devices and IoT sensors"""
    collector = MedicalDeviceCollector()
    
    try:
        # Get vital signs from monitoring devices
        vital_signs = collector.get_vital_signs(hours_back=4)
        
        # Get imaging data metadata
        imaging_data = collector.get_imaging_metadata(hours_back=4)
        
        # Get laboratory equipment data
        lab_equipment_data = collector.get_lab_equipment_data(hours_back=4)
        
        # Get infusion pump data
        infusion_data = collector.get_infusion_pump_data(hours_back=4)
        
        # Get ventilator data
        ventilator_data = collector.get_ventilator_data(hours_back=4)
        
        device_data = {
            'vital_signs': vital_signs,
            'imaging_metadata': imaging_data,
            'lab_equipment': lab_equipment_data,
            'infusion_pumps': infusion_data,
            'ventilators': ventilator_data,
            'extraction_time': datetime.now().isoformat(),
            'source': 'medical_devices'
        }
        
        logging.info(f"Extracted medical device data: {len(vital_signs)} vital sign records")
        return device_data
        
    except Exception as e:
        logging.error(f"Error extracting medical device data: {str(e)}")
        raise

def extract_lab_results(**context) -> Dict[str, Any]:
    """Extract laboratory results and test data"""
    collector = LabResultsCollector()
    anonymizer = HealthDataAnonymizer()
    
    try:
        # Get lab results
        lab_results = collector.get_lab_results(hours_back=4)
        
        # Get pathology reports
        pathology_reports = collector.get_pathology_reports(hours_back=4)
        
        # Get radiology reports
        radiology_reports = collector.get_radiology_reports(hours_back=4)
        
        # Get microbiology results
        microbiology_results = collector.get_microbiology_results(hours_back=4)
        
        # Anonymize lab data
        anonymized_lab_data = {
            'lab_results': anonymizer.anonymize_lab_results(lab_results),
            'pathology_reports': anonymizer.anonymize_pathology_reports(pathology_reports),
            'radiology_reports': anonymizer.anonymize_radiology_reports(radiology_reports),
            'microbiology_results': anonymizer.anonymize_microbiology_results(microbiology_results),
            'extraction_time': datetime.now().isoformat(),
            'source': 'laboratory_systems'
        }
        
        logging.info(f"Extracted lab data: {len(lab_results)} lab results")
        return anonymized_lab_data
        
    except Exception as e:
        logging.error(f"Error extracting lab results: {str(e)}")
        raise

def extract_insurance_claims(**context) -> Dict[str, Any]:
    """Extract insurance claims and billing data"""
    collector = InsuranceClaimsCollector()
    anonymizer = HealthDataAnonymizer()
    
    try:
        # Get insurance claims
        claims = collector.get_claims(hours_back=4)
        
        # Get billing data
        billing_data = collector.get_billing_data(hours_back=4)
        
        # Get prior authorizations
        prior_auths = collector.get_prior_authorizations(hours_back=4)
        
        # Get payment data
        payments = collector.get_payment_data(hours_back=4)
        
        # Anonymize financial data
        anonymized_claims_data = {
            'claims': anonymizer.anonymize_claims_data(claims),
            'billing': anonymizer.anonymize_billing_data(billing_data),
            'prior_authorizations': anonymizer.anonymize_prior_auth_data(prior_auths),
            'payments': anonymizer.anonymize_payment_data(payments),
            'extraction_time': datetime.now().isoformat(),
            'source': 'insurance_systems'
        }
        
        logging.info(f"Extracted insurance data: {len(claims)} claims")
        return anonymized_claims_data
        
    except Exception as e:
        logging.error(f"Error extracting insurance claims: {str(e)}")
        raise

def validate_hipaa_compliance(**context) -> bool:
    """Validate HIPAA compliance of extracted data"""
    compliance_checker = HIPAAComplianceChecker()
    
    # Pull data from previous tasks
    ehr_data = context['ti'].xcom_pull(task_ids='extract_ehr_data')
    device_data = context['ti'].xcom_pull(task_ids='extract_medical_device_data')
    lab_data = context['ti'].xcom_pull(task_ids='extract_lab_results')
    claims_data = context['ti'].xcom_pull(task_ids='extract_insurance_claims')
    
    validation_results = []
    
    try:
        # Validate EHR data compliance
        if ehr_data:
            ehr_validation = compliance_checker.validate_ehr_data(ehr_data)
            validation_results.append(ehr_validation)
        
        # Validate device data compliance
        if device_data:
            device_validation = compliance_checker.validate_device_data(device_data)
            validation_results.append(device_validation)
        
        # Validate lab data compliance
        if lab_data:
            lab_validation = compliance_checker.validate_lab_data(lab_data)
            validation_results.append(lab_validation)
        
        # Validate claims data compliance
        if claims_data:
            claims_validation = compliance_checker.validate_claims_data(claims_data)
            validation_results.append(claims_validation)
        
        # Check overall compliance
        all_compliant = all(result['compliant'] for result in validation_results)
        
        if not all_compliant:
            failed_validations = [r for r in validation_results if not r['compliant']]
            logging.error(f"HIPAA compliance validation failed: {failed_validations}")
            
            # Store compliance issues for audit
            context['ti'].xcom_push(key='compliance_issues', value=failed_validations)
            
            # In production, this would trigger alerts and potentially stop processing
            raise ValueError("HIPAA compliance validation failed")
        
        logging.info("All data passed HIPAA compliance validation")
        return True
        
    except Exception as e:
        logging.error(f"Error in HIPAA compliance validation: {str(e)}")
        raise

def convert_to_fhir(**context) -> Dict[str, Any]:
    """Convert healthcare data to FHIR format"""
    fhir_processor = FHIRProcessor()
    
    # Pull data from previous tasks
    ehr_data = context['ti'].xcom_pull(task_ids='extract_ehr_data')
    device_data = context['ti'].xcom_pull(task_ids='extract_medical_device_data')
    lab_data = context['ti'].xcom_pull(task_ids='extract_lab_results')
    claims_data = context['ti'].xcom_pull(task_ids='extract_insurance_claims')
    
    try:
        fhir_resources = {}
        
        # Convert EHR data to FHIR
        if ehr_data:
            fhir_resources['patients'] = fhir_processor.convert_patients_to_fhir(ehr_data['patients'])
            fhir_resources['encounters'] = fhir_processor.convert_encounters_to_fhir(ehr_data['encounters'])
            fhir_resources['conditions'] = fhir_processor.convert_diagnoses_to_fhir(ehr_data['diagnoses'])
            fhir_resources['medications'] = fhir_processor.convert_medications_to_fhir(ehr_data['medications'])
            fhir_resources['procedures'] = fhir_processor.convert_procedures_to_fhir(ehr_data['procedures'])
        
        # Convert device data to FHIR
        if device_data:
            fhir_resources['observations'] = fhir_processor.convert_vital_signs_to_fhir(device_data['vital_signs'])
            fhir_resources['diagnostic_reports'] = fhir_processor.convert_imaging_to_fhir(device_data['imaging_metadata'])
        
        # Convert lab data to FHIR
        if lab_data:
            fhir_resources['lab_observations'] = fhir_processor.convert_lab_results_to_fhir(lab_data['lab_results'])
            fhir_resources['diagnostic_reports'].extend(
                fhir_processor.convert_pathology_to_fhir(lab_data['pathology_reports'])
            )
        
        # Convert claims data to FHIR
        if claims_data:
            fhir_resources['claims'] = fhir_processor.convert_claims_to_fhir(claims_data['claims'])
            fhir_resources['coverage'] = fhir_processor.convert_coverage_to_fhir(claims_data['billing'])
        
        fhir_bundle = {
            'resourceType': 'Bundle',
            'id': f"healthcare-bundle-{datetime.now().strftime('%Y%m%d%H%M%S')}",
            'type': 'collection',
            'timestamp': datetime.now().isoformat(),
            'entry': fhir_resources
        }
        
        logging.info(f"Converted data to FHIR format: {len(fhir_resources)} resource types")
        return fhir_bundle
        
    except Exception as e:
        logging.error(f"Error converting to FHIR format: {str(e)}")
        raise

def load_to_delta_lake(**context) -> None:
    """Load healthcare data to Delta Lake"""
    delta_client = DeltaLakeClient(DELTA_LAKE_PATH)
    
    # Pull data from previous tasks
    ehr_data = context['ti'].xcom_pull(task_ids='extract_ehr_data')
    device_data = context['ti'].xcom_pull(task_ids='extract_medical_device_data')
    lab_data = context['ti'].xcom_pull(task_ids='extract_lab_results')
    claims_data = context['ti'].xcom_pull(task_ids='extract_insurance_claims')
    fhir_data = context['ti'].xcom_pull(task_ids='convert_to_fhir')
    
    try:
        # Load EHR data
        if ehr_data:
            delta_client.write_table('patients', ehr_data['patients'])
            delta_client.write_table('encounters', ehr_data['encounters'])
            delta_client.write_table('diagnoses', ehr_data['diagnoses'])
            delta_client.write_table('medications', ehr_data['medications'])
            delta_client.write_table('procedures', ehr_data['procedures'])
            logging.info("Loaded EHR data to Delta Lake")
        
        # Load device data
        if device_data:
            delta_client.write_table('vital_signs', device_data['vital_signs'])
            delta_client.write_table('medical_devices', device_data['lab_equipment'])
            logging.info("Loaded medical device data to Delta Lake")
        
        # Load lab data
        if lab_data:
            delta_client.write_table('lab_results', lab_data['lab_results'])
            delta_client.write_table('pathology_reports', lab_data['pathology_reports'])
            delta_client.write_table('radiology_reports', lab_data['radiology_reports'])
            logging.info("Loaded laboratory data to Delta Lake")
        
        # Load claims data
        if claims_data:
            delta_client.write_table('insurance_claims', claims_data['claims'])
            delta_client.write_table('billing_data', claims_data['billing'])
            logging.info("Loaded insurance claims data to Delta Lake")
        
        # Load FHIR data
        if fhir_data:
            delta_client.write_table('fhir_resources', [fhir_data])
            logging.info("Loaded FHIR data to Delta Lake")
            
    except Exception as e:
        logging.error(f"Error loading data to Delta Lake: {str(e)}")
        raise

def create_patient_journey(**context) -> None:
    """Create patient journey analytics"""
    try:
        # This would typically be a Spark job
        spark_job_params = {
            'spark_jar_task': {
                'main_class_name': 'com.healthcare.analytics.PatientJourneyAnalytics',
                'parameters': [
                    '--input-path', DELTA_LAKE_PATH,
                    '--output-path', f"{DELTA_LAKE_PATH}/patient_journeys",
                    '--date', context['ds']
                ]
            }
        }
        
        # This would be submitted to Databricks or Spark cluster
        logging.info("Patient journey analytics job would be submitted here")
        
    except Exception as e:
        logging.error(f"Error creating patient journey analytics: {str(e)}")
        raise

def generate_clinical_insights(**context) -> None:
    """Generate clinical decision support insights"""
    try:
        # This would run ML models for clinical insights
        spark_job_params = {
            'spark_jar_task': {
                'main_class_name': 'com.healthcare.ml.ClinicalInsights',
                'parameters': [
                    '--input-path', DELTA_LAKE_PATH,
                    '--model-path', f"{DELTA_LAKE_PATH}/models",
                    '--output-path', f"{DELTA_LAKE_PATH}/clinical_insights",
                    '--date', context['ds']
                ]
            }
        }
        
        logging.info("Clinical insights generation job would be submitted here")
        
    except Exception as e:
        logging.error(f"Error generating clinical insights: {str(e)}")
        raise

# Task definitions
with TaskGroup("data_extraction", dag=dag) as extraction_group:
    
    extract_ehr = PythonOperator(
        task_id='extract_ehr_data',
        python_callable=extract_ehr_data,
        pool='healthcare_api_pool',
    )
    
    extract_devices = PythonOperator(
        task_id='extract_medical_device_data',
        python_callable=extract_medical_device_data,
        pool='device_pool',
    )
    
    extract_labs = PythonOperator(
        task_id='extract_lab_results',
        python_callable=extract_lab_results,
        pool='healthcare_api_pool',
    )
    
    extract_claims = PythonOperator(
        task_id='extract_insurance_claims',
        python_callable=extract_insurance_claims,
        pool='healthcare_api_pool',
    )

validate_compliance = PythonOperator(
    task_id='validate_hipaa_compliance',
    python_callable=validate_hipaa_compliance,
    dag=dag,
)

convert_fhir = PythonOperator(
    task_id='convert_to_fhir',
    python_callable=convert_to_fhir,
    dag=dag,
)

load_delta = PythonOperator(
    task_id='load_to_delta_lake',
    python_callable=load_to_delta_lake,
    dag=dag,
)

# Analytics tasks
patient_journey = PythonOperator(
    task_id='create_patient_journey',
    python_callable=create_patient_journey,
    dag=dag,
)

clinical_insights = PythonOperator(
    task_id='generate_clinical_insights',
    python_callable=generate_clinical_insights,
    dag=dag,
)

# Data quality and audit
audit_log = BashOperator(
    task_id='create_audit_log',
    bash_command='''
    echo "Healthcare data processing completed at $(date)" >> /opt/airflow/logs/healthcare_audit.log
    echo "HIPAA compliance validated: {{ ti.xcom_pull(task_ids='validate_hipaa_compliance') }}" >> /opt/airflow/logs/healthcare_audit.log
    ''',
    dag=dag,
)

# Task dependencies
extraction_group >> validate_compliance >> convert_fhir >> load_delta >> [patient_journey, clinical_insights] >> audit_log