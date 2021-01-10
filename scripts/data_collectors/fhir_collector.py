"""
FHIR Data Collector for Healthcare Systems
Handles HL7 FHIR R4 compliant healthcare data ingestion
"""

import os
import json
import logging
import requests
from typing import Dict, List, Any, Optional
from datetime import datetime, timedelta
import base64
from fhirclient import client
from fhirclient.models import patient, observation, condition, medication, encounter
import hashlib

class FHIRCollector:
    """HL7 FHIR R4 compliant healthcare data collector"""
    
    def __init__(self):
        # FHIR server configuration
        self.fhir_base_url = os.getenv('FHIR_BASE_URL', 'http://hapi.fhir.org/baseR4')
        self.client_id = os.getenv('FHIR_CLIENT_ID')
        self.client_secret = os.getenv('FHIR_CLIENT_SECRET')
        
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # Initialize FHIR client
        self.smart_client = None
        self._initialize_client()
        
        # HIPAA compliance settings
        self.anonymize_data = True
        self.encryption_key = os.getenv('ENCRYPTION_KEY', 'default-key-change-in-production')
    
    def _initialize_client(self) -> None:
        """Initialize FHIR client with authentication"""
        try:
            settings = {
                'app_id': self.client_id or 'healthstream-collector',
                'api_base': self.fhir_base_url
            }
            
            self.smart_client = client.FHIRClient(settings=settings)
            self.logger.info(f"Initialized FHIR client for {self.fhir_base_url}")
            
        except Exception as e:
            self.logger.error(f"Error initializing FHIR client: {str(e)}")
            # Fallback to direct HTTP requests
            self.smart_client = None
    
    def _make_fhir_request(self, resource_type: str, params: Dict[str, str] = None) -> Dict[str, Any]:
        """Make authenticated FHIR API request"""
        try:
            url = f"{self.fhir_base_url}/{resource_type}"
            
            headers = {
                'Accept': 'application/fhir+json',
                'Content-Type': 'application/fhir+json'
            }
            
            # Add authentication if available
            if self.client_id and self.client_secret:
                auth_string = base64.b64encode(f"{self.client_id}:{self.client_secret}".encode()).decode()
                headers['Authorization'] = f"Basic {auth_string}"
            
            response = requests.get(url, headers=headers, params=params, timeout=30)
            response.raise_for_status()
            
            return response.json()
            
        except requests.exceptions.RequestException as e:
            self.logger.error(f"FHIR API request failed: {str(e)}")
            raise
    
    def _anonymize_patient_data(self, patient_data: Dict[str, Any]) -> Dict[str, Any]:
        """Anonymize patient data for HIPAA compliance"""
        if not self.anonymize_data:
            return patient_data
        
        try:
            # Create anonymized copy
            anonymized = patient_data.copy()
            
            # Hash patient ID
            if 'id' in anonymized:
                anonymized['id'] = self._hash_identifier(anonymized['id'])
            
            # Remove or hash direct identifiers
            identifiers_to_remove = [
                'name', 'telecom', 'address', 'photo', 'contact'
            ]
            
            for identifier in identifiers_to_remove:
                if identifier in anonymized:
                    if identifier == 'name':
                        # Replace with anonymized name
                        anonymized[identifier] = [{'text': f"Patient_{self._hash_identifier(patient_data.get('id', 'unknown'))[:8]}"}]
                    else:
                        del anonymized[identifier]
            
            # Generalize birth date to year only
            if 'birthDate' in anonymized:
                birth_date = anonymized['birthDate']
                if len(birth_date) >= 4:
                    anonymized['birthDate'] = birth_date[:4] + '-01-01'  # Keep only year
            
            # Add anonymization metadata
            anonymized['_anonymized'] = {
                'timestamp': datetime.now().isoformat(),
                'method': 'hash_and_generalize'
            }
            
            return anonymized
            
        except Exception as e:
            self.logger.error(f"Error anonymizing patient data: {str(e)}")
            return patient_data
    
    def _hash_identifier(self, identifier: str) -> str:
        """Create consistent hash for identifiers"""
        return hashlib.sha256(f"{identifier}{self.encryption_key}".encode()).hexdigest()[:16]
    
    def get_patients(self, limit: int = 100, last_updated: str = None) -> List[Dict[str, Any]]:
        """Get patient resources"""
        try:
            params = {'_count': str(limit)}
            
            if last_updated:
                params['_lastUpdated'] = f"gt{last_updated}"
            
            response = self._make_fhir_request('Patient', params)
            
            patients = []
            if 'entry' in response:
                for entry in response['entry']:
                    if 'resource' in entry:
                        patient_data = entry['resource']
                        
                        # Anonymize patient data
                        anonymized_patient = self._anonymize_patient_data(patient_data)
                        
                        # Extract key information
                        processed_patient = {
                            'patient_id': anonymized_patient.get('id'),
                            'gender': anonymized_patient.get('gender'),
                            'birth_date': anonymized_patient.get('birthDate'),
                            'active': anonymized_patient.get('active', True),
                            'deceased': anonymized_patient.get('deceasedBoolean', False),
                            'marital_status': self._extract_coding_value(anonymized_patient.get('maritalStatus')),
                            'language': self._extract_language(anonymized_patient.get('communication', [])),
                            'last_updated': anonymized_patient.get('meta', {}).get('lastUpdated'),
                            'resource_type': 'Patient',
                            'collected_at': datetime.now().isoformat()
                        }
                        
                        patients.append(processed_patient)
            
            self.logger.info(f"Collected {len(patients)} patient records")
            return patients
            
        except Exception as e:
            self.logger.error(f"Error collecting patient data: {str(e)}")
            return []
    
    def get_observations(self, patient_id: str = None, limit: int = 100, 
                        last_updated: str = None) -> List[Dict[str, Any]]:
        """Get observation resources (lab results, vital signs, etc.)"""
        try:
            params = {'_count': str(limit)}
            
            if patient_id:
                params['patient'] = patient_id
            
            if last_updated:
                params['_lastUpdated'] = f"gt{last_updated}"
            
            response = self._make_fhir_request('Observation', params)
            
            observations = []
            if 'entry' in response:
                for entry in response['entry']:
                    if 'resource' in entry:
                        obs_data = entry['resource']
                        
                        # Extract observation information
                        processed_obs = {
                            'observation_id': obs_data.get('id'),
                            'patient_id': self._extract_patient_reference(obs_data.get('subject')),
                            'status': obs_data.get('status'),
                            'category': self._extract_coding_value(obs_data.get('category', [{}])[0] if obs_data.get('category') else {}),
                            'code': self._extract_coding_value(obs_data.get('code')),
                            'effective_datetime': obs_data.get('effectiveDateTime'),
                            'value': self._extract_observation_value(obs_data),
                            'unit': self._extract_observation_unit(obs_data),
                            'reference_range': self._extract_reference_range(obs_data.get('referenceRange', [])),
                            'interpretation': self._extract_coding_value(obs_data.get('interpretation', [{}])[0] if obs_data.get('interpretation') else {}),
                            'encounter_id': self._extract_encounter_reference(obs_data.get('encounter')),
                            'performer': self._extract_performer(obs_data.get('performer', [])),
                            'last_updated': obs_data.get('meta', {}).get('lastUpdated'),
                            'resource_type': 'Observation',
                            'collected_at': datetime.now().isoformat()
                        }
                        
                        observations.append(processed_obs)
            
            self.logger.info(f"Collected {len(observations)} observation records")
            return observations
            
        except Exception as e:
            self.logger.error(f"Error collecting observation data: {str(e)}")
            return []
    
    def get_conditions(self, patient_id: str = None, limit: int = 100,
                      last_updated: str = None) -> List[Dict[str, Any]]:
        """Get condition resources (diagnoses, problems)"""
        try:
            params = {'_count': str(limit)}
            
            if patient_id:
                params['patient'] = patient_id
            
            if last_updated:
                params['_lastUpdated'] = f"gt{last_updated}"
            
            response = self._make_fhir_request('Condition', params)
            
            conditions = []
            if 'entry' in response:
                for entry in response['entry']:
                    if 'resource' in entry:
                        condition_data = entry['resource']
                        
                        # Extract condition information
                        processed_condition = {
                            'condition_id': condition_data.get('id'),
                            'patient_id': self._extract_patient_reference(condition_data.get('subject')),
                            'clinical_status': self._extract_coding_value(condition_data.get('clinicalStatus')),
                            'verification_status': self._extract_coding_value(condition_data.get('verificationStatus')),
                            'category': self._extract_coding_value(condition_data.get('category', [{}])[0] if condition_data.get('category') else {}),
                            'severity': self._extract_coding_value(condition_data.get('severity')),
                            'code': self._extract_coding_value(condition_data.get('code')),
                            'onset_datetime': condition_data.get('onsetDateTime'),
                            'onset_age': self._extract_age(condition_data.get('onsetAge')),
                            'recorded_date': condition_data.get('recordedDate'),
                            'encounter_id': self._extract_encounter_reference(condition_data.get('encounter')),
                            'recorder': self._extract_practitioner_reference(condition_data.get('recorder')),
                            'asserter': self._extract_practitioner_reference(condition_data.get('asserter')),
                            'last_updated': condition_data.get('meta', {}).get('lastUpdated'),
                            'resource_type': 'Condition',
                            'collected_at': datetime.now().isoformat()
                        }
                        
                        conditions.append(processed_condition)
            
            self.logger.info(f"Collected {len(conditions)} condition records")
            return conditions
            
        except Exception as e:
            self.logger.error(f"Error collecting condition data: {str(e)}")
            return []
    
    def get_medications(self, patient_id: str = None, limit: int = 100,
                       last_updated: str = None) -> List[Dict[str, Any]]:
        """Get medication resources"""
        try:
            params = {'_count': str(limit)}
            
            if patient_id:
                params['patient'] = patient_id
            
            if last_updated:
                params['_lastUpdated'] = f"gt{last_updated}"
            
            response = self._make_fhir_request('MedicationRequest', params)
            
            medications = []
            if 'entry' in response:
                for entry in response['entry']:
                    if 'resource' in entry:
                        med_data = entry['resource']
                        
                        # Extract medication information
                        processed_med = {
                            'medication_request_id': med_data.get('id'),
                            'patient_id': self._extract_patient_reference(med_data.get('subject')),
                            'status': med_data.get('status'),
                            'intent': med_data.get('intent'),
                            'category': self._extract_coding_value(med_data.get('category', [{}])[0] if med_data.get('category') else {}),
                            'medication_code': self._extract_medication_code(med_data.get('medicationCodeableConcept')),
                            'authored_on': med_data.get('authoredOn'),
                            'requester': self._extract_practitioner_reference(med_data.get('requester')),
                            'dosage_instruction': self._extract_dosage_instruction(med_data.get('dosageInstruction', [])),
                            'dispense_request': self._extract_dispense_request(med_data.get('dispenseRequest')),
                            'encounter_id': self._extract_encounter_reference(med_data.get('encounter')),
                            'last_updated': med_data.get('meta', {}).get('lastUpdated'),
                            'resource_type': 'MedicationRequest',
                            'collected_at': datetime.now().isoformat()
                        }
                        
                        medications.append(processed_med)
            
            self.logger.info(f"Collected {len(medications)} medication records")
            return medications
            
        except Exception as e:
            self.logger.error(f"Error collecting medication data: {str(e)}")
            return []
    
    def get_encounters(self, patient_id: str = None, limit: int = 100,
                      last_updated: str = None) -> List[Dict[str, Any]]:
        """Get encounter resources (visits, admissions)"""
        try:
            params = {'_count': str(limit)}
            
            if patient_id:
                params['patient'] = patient_id
            
            if last_updated:
                params['_lastUpdated'] = f"gt{last_updated}"
            
            response = self._make_fhir_request('Encounter', params)
            
            encounters = []
            if 'entry' in response:
                for entry in response['entry']:
                    if 'resource' in entry:
                        encounter_data = entry['resource']
                        
                        # Extract encounter information
                        processed_encounter = {
                            'encounter_id': encounter_data.get('id'),
                            'patient_id': self._extract_patient_reference(encounter_data.get('subject')),
                            'status': encounter_data.get('status'),
                            'class': self._extract_coding_value(encounter_data.get('class')),
                            'type': self._extract_coding_value(encounter_data.get('type', [{}])[0] if encounter_data.get('type') else {}),
                            'service_type': self._extract_coding_value(encounter_data.get('serviceType')),
                            'priority': self._extract_coding_value(encounter_data.get('priority')),
                            'period_start': encounter_data.get('period', {}).get('start'),
                            'period_end': encounter_data.get('period', {}).get('end'),
                            'length': self._extract_duration(encounter_data.get('length')),
                            'reason_code': self._extract_coding_value(encounter_data.get('reasonCode', [{}])[0] if encounter_data.get('reasonCode') else {}),
                            'hospitalization': self._extract_hospitalization(encounter_data.get('hospitalization')),
                            'location': self._extract_encounter_location(encounter_data.get('location', [])),
                            'participant': self._extract_encounter_participant(encounter_data.get('participant', [])),
                            'last_updated': encounter_data.get('meta', {}).get('lastUpdated'),
                            'resource_type': 'Encounter',
                            'collected_at': datetime.now().isoformat()
                        }
                        
                        encounters.append(processed_encounter)
            
            self.logger.info(f"Collected {len(encounters)} encounter records")
            return encounters
            
        except Exception as e:
            self.logger.error(f"Error collecting encounter data: {str(e)}")
            return []
    
    # Helper methods for data extraction
    def _extract_coding_value(self, coding_data: Dict[str, Any]) -> Optional[Dict[str, str]]:
        """Extract coding information"""
        if not coding_data:
            return None
        
        coding = coding_data.get('coding', [{}])[0] if coding_data.get('coding') else {}
        
        return {
            'system': coding.get('system'),
            'code': coding.get('code'),
            'display': coding.get('display'),
            'text': coding_data.get('text')
        }
    
    def _extract_patient_reference(self, subject: Dict[str, Any]) -> Optional[str]:
        """Extract patient ID from reference"""
        if not subject:
            return None
        
        reference = subject.get('reference', '')
        if reference.startswith('Patient/'):
            return reference.replace('Patient/', '')
        
        return reference
    
    def _extract_observation_value(self, obs_data: Dict[str, Any]) -> Any:
        """Extract observation value"""
        value_fields = [
            'valueQuantity', 'valueCodeableConcept', 'valueString',
            'valueBoolean', 'valueInteger', 'valueRange', 'valueRatio',
            'valueSampledData', 'valueTime', 'valueDateTime', 'valuePeriod'
        ]
        
        for field in value_fields:
            if field in obs_data:
                value_data = obs_data[field]
                if field == 'valueQuantity':
                    return value_data.get('value')
                elif field == 'valueCodeableConcept':
                    return self._extract_coding_value(value_data)
                else:
                    return value_data
        
        return None
    
    def _extract_observation_unit(self, obs_data: Dict[str, Any]) -> Optional[str]:
        """Extract observation unit"""
        if 'valueQuantity' in obs_data:
            return obs_data['valueQuantity'].get('unit')
        return None
    
    def _extract_reference_range(self, ref_ranges: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Extract reference ranges"""
        ranges = []
        for ref_range in ref_ranges:
            range_data = {
                'low': ref_range.get('low', {}).get('value'),
                'high': ref_range.get('high', {}).get('value'),
                'type': self._extract_coding_value(ref_range.get('type')),
                'text': ref_range.get('text')
            }
            ranges.append(range_data)
        
        return ranges
    
    def _extract_language(self, communications: List[Dict[str, Any]]) -> Optional[str]:
        """Extract preferred language"""
        for comm in communications:
            if comm.get('preferred'):
                language = comm.get('language', {})
                return self._extract_coding_value(language)
        
        return None
    
    def _extract_encounter_reference(self, encounter: Dict[str, Any]) -> Optional[str]:
        """Extract encounter ID from reference"""
        if not encounter:
            return None
        
        reference = encounter.get('reference', '')
        if reference.startswith('Encounter/'):
            return reference.replace('Encounter/', '')
        
        return reference
    
    def _extract_practitioner_reference(self, practitioner: Dict[str, Any]) -> Optional[str]:
        """Extract practitioner ID from reference"""
        if not practitioner:
            return None
        
        reference = practitioner.get('reference', '')
        if reference.startswith('Practitioner/'):
            return reference.replace('Practitioner/', '')
        
        return reference
    
    def _extract_performer(self, performers: List[Dict[str, Any]]) -> List[str]:
        """Extract performer references"""
        performer_ids = []
        for performer in performers:
            ref = performer.get('reference', '')
            if ref:
                performer_ids.append(ref)
        
        return performer_ids
    
    def _extract_age(self, age_data: Dict[str, Any]) -> Optional[float]:
        """Extract age value"""
        if not age_data:
            return None
        
        return age_data.get('value')
    
    def _extract_medication_code(self, medication: Dict[str, Any]) -> Optional[Dict[str, str]]:
        """Extract medication coding"""
        return self._extract_coding_value(medication)
    
    def _extract_dosage_instruction(self, dosages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Extract dosage instructions"""
        instructions = []
        for dosage in dosages:
            instruction = {
                'text': dosage.get('text'),
                'timing': dosage.get('timing'),
                'route': self._extract_coding_value(dosage.get('route')),
                'dose_quantity': dosage.get('doseAndRate', [{}])[0].get('doseQuantity', {}).get('value') if dosage.get('doseAndRate') else None
            }
            instructions.append(instruction)
        
        return instructions
    
    def _extract_dispense_request(self, dispense: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Extract dispense request information"""
        if not dispense:
            return None
        
        return {
            'validity_period': dispense.get('validityPeriod'),
            'number_of_repeats': dispense.get('numberOfRepeatsAllowed'),
            'quantity': dispense.get('quantity', {}).get('value'),
            'expected_supply_duration': dispense.get('expectedSupplyDuration', {}).get('value')
        }
    
    def _extract_duration(self, duration: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Extract duration information"""
        if not duration:
            return None
        
        return {
            'value': duration.get('value'),
            'unit': duration.get('unit'),
            'system': duration.get('system'),
            'code': duration.get('code')
        }
    
    def _extract_hospitalization(self, hosp: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Extract hospitalization information"""
        if not hosp:
            return None
        
        return {
            'pre_admission_identifier': hosp.get('preAdmissionIdentifier'),
            'origin': hosp.get('origin', {}).get('reference'),
            'admit_source': self._extract_coding_value(hosp.get('admitSource')),
            'discharge_disposition': self._extract_coding_value(hosp.get('dischargeDisposition'))
        }
    
    def _extract_encounter_location(self, locations: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Extract encounter locations"""
        location_data = []
        for location in locations:
            loc_data = {
                'location': location.get('location', {}).get('reference'),
                'status': location.get('status'),
                'period': location.get('period')
            }
            location_data.append(loc_data)
        
        return location_data
    
    def _extract_encounter_participant(self, participants: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Extract encounter participants"""
        participant_data = []
        for participant in participants:
            part_data = {
                'type': self._extract_coding_value(participant.get('type', [{}])[0] if participant.get('type') else {}),
                'period': participant.get('period'),
                'individual': participant.get('individual', {}).get('reference')
            }
            participant_data.append(part_data)
        
        return participant_data