#!/usr/bin/env python3
"""
EJN Auto-Sync Script
Periodično ažuriranje podataka iz EJN OData API
"""

import sqlite3
import requests
import json
from datetime import datetime
import time

API_BASE = "https://open.ejn.gov.ba"
DB_PATH = "ejn_data.db"

ENDPOINTS = ['AdministrativeUnits', 'AdministrativeUnitsBase', 'AnnouncementAnnualNotices', 'AnnouncementAnnualNoticesBase', 'AnnouncementDecisions', 'AnnouncementDecisionsBase', 'AnnouncementNpsProcurements', 'AnnouncementNpsProcurementsBase', 'AnnouncementPiNotices', 'AnnouncementPiNoticesBase', 'AnnouncementProcedureCalls', 'AnnouncementProcedureCallsBase', 'AnnouncementProcedureNotices', 'AnnouncementProcedureNoticesBase', 'AnnouncementProcedureReports', 'AnnouncementProcedureReportsBase', 'AnnouncementProcurementPlans', 'AnnouncementProcurementPlansBase', 'AnnouncementQsNotices', 'AnnouncementQsNoticesBase', 'AnnouncementStandaloneExAnteNotices', 'AnnouncementStandaloneExAnteNoticesBase', 'AnnouncementNegotiatedProcedureInformations', 'AnnouncementNegotiatedProcedureInformationsBase', 'AnnualMasterAgreementAwardNotices', 'AnnualMasterAgreementAwardNoticesBase', 'AnnualNoticeCpvCodeLinks', 'AnnualNotices', 'AnnualNoticesBase', 'AuctionParticipations', 'AuctionParticipationsBase', 'Auctions', 'AuctionsBase', 'AwardNotices', 'AwardNoticesBase', 'Awards', 'AwardsBase', 'BiddingInvitations', 'BiddingInvitationsBase', 'BusinessSizeCategories', 'CalendarYears', 'Cities', 'CitiesBase', 'ContractCategories', 'ContractingAuthorities', 'ContractingAuthoritiesBase', 'ContractingAuthorityActivityTypes', 'LotContracts', 'LotContractsBase', 'ContractSubcategories', 'ContractSubcategoriesBase', 'Countries', 'CpvCodes', 'CpvCodesBase', 'Decisions', 'DecisionsBase', 'ExAnteNotices', 'ExAnteNoticesBase', 'ExemptionCpvCodeLinks', 'Exemptions', 'ExemptionsBase', 'FundingSources', 'FundingSourcesBase', 'LotCpvCodeLinks', 'Lots', 'LotsBase', 'LotSubcriterions', 'LotSubcriterionsBase', 'NpsCategories', 'NpsProcurementAnnualNotices', 'NpsProcurementAnnualNoticesBase', 'NpsProcurementAwards', 'NpsProcurementAwardsBase', 'NpsProcurementExAnteNotices', 'NpsProcurementExAnteNoticesBase', 'NpsProcurementNotices', 'NpsProcurementNoticesBase', 'NpsProcurements', 'NpsProcurementsBase', 'NpsProcurementTerminations', 'NpsProcurementTerminationsBase', 'PiNoticeCpvCodeLinks', 'PiNotices', 'PiNoticesBase', 'PlannedProcurements', 'PlannedProcurementsBase', 'Procedures', 'ProceduresBase', 'ProcedureContractSummariesBase', 'ProcedureContractSummaries', 'NpsProcurementContractSummariesBase', 'NpsProcurementContractSummaries', 'ProcurementNotices', 'ProcurementNoticesBase', 'ProcurementPlans', 'ProcurementPlansBase', 'QsNoticeCpvCodeLinks', 'QsNotices', 'QsNoticesBase', 'RegulationQuotes', 'RegulationQuotesBase', 'RegulationQuoteTerminationTypeLinks', 'Regulations', 'Resolutions', 'ResolutionsBase', 'StandaloneExAnteNoticeAwards', 'StandaloneExAnteNoticeAwardsBase', 'StandaloneExAnteNoticeCpvCodeLinks', 'StandaloneExAnteNotices', 'StandaloneExAnteNoticesBase', 'SupplierActivityTypes', 'SupplierGroups', 'SupplierGroupSupplierLinks', 'SupplierGroupUnregisteredSupplierLinks', 'Suppliers', 'SuppliersBase', 'SupplierActivityTypeLinksBase', 'SupplierActivityTypeLinks', 'TerminationNotices', 'TerminationNoticesBase', 'Terminations', 'TerminationsBase', 'TerminationTypes', 'UnregisteredSuppliers', 'UnregisteredSuppliersBase', 'NegotiatedProcedureInformations', 'NegotiatedProcedureInformationsBase']

def sync_endpoint(endpoint):
    """Sinhronizuje jedan endpoint"""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    url = f"{API_BASE}/{endpoint}"
    
    # Get actual count from local DB to determine initial skip
    local_db_count_at_start = 0
    try:
        cursor.execute(f"SELECT COUNT(*) FROM \"{endpoint}\"") # Quote table name
        local_db_count_at_start = cursor.fetchone()[0]
    except sqlite3.OperationalError:
        # Table might not exist yet, or other DB error
        pass 
    
    skip = local_db_count_at_start
    total_records_api = 0 # This will be updated with actual API count from first response
    
    headers = {
        'accept': 'application/json;odata.metadata=minimal;odata.streaming=true'
    }
    
    print(f"Sinhronizujem {endpoint}...")
    if local_db_count_at_start > 0:
        # Try to get total_records from metadata for initial display
        cursor.execute("SELECT total_records FROM _sync_metadata WHERE endpoint = ?", (endpoint,))
        metadata_total = cursor.fetchone()
        if metadata_total and metadata_total[0] is not None:
            total_records_api = metadata_total[0]
        print(f"  Nastavljam od {local_db_count_at_start} zapisa (očekivano ukupno {total_records_api if total_records_api > 0 else 'nepoznato'})...")
    
    current_fetched_in_session = 0 # Records fetched in the current run
    
    while True:
        try:
            params = {
                'ietfTag': 'bs-latn-ba',
                '$top': 1000,
                '$skip': skip,
                '$count': 'true'
            }
            
            response = requests.get(url, params=params, headers=headers, timeout=30)
            
            if response.status_code != 200:
                error_message = f"HTTP {response.status_code}: {response.text[:200]}"
                print(f"  ✗ {error_message}")
                # Update metadata with error
                cursor.execute("""
                    INSERT OR REPLACE INTO _sync_metadata 
                    (endpoint, last_sync, records_count, total_records, last_error)
                    VALUES (?, ?, ?, ?, ?)
                """, (endpoint, datetime.now().isoformat(), local_db_count_at_start + current_fetched_in_session, total_records_api, error_message))
                conn.commit()
                break
            
            data = response.json()
            items = data.get('value', [])
            current_total_count_from_api = data.get('@odata.count', 0) # Ukupan broj zapisa na serveru
            
            # Update total_records_api with the most current value from the API
            if current_total_count_from_api > 0:
                total_records_api = current_total_count_from_api

            if not items:
                # If no items are returned and we've already fetched some, it means we're at the end
                if current_fetched_in_session > 0:
                    print(f"  Preuzeto {local_db_count_at_start + current_fetched_in_session}/{total_records_api} zapisa...")
                break
            
            current_fetched_in_session += len(items)
            
            print(f"  Preuzeto {local_db_count_at_start + current_fetched_in_session}/{total_records_api} zapisa...", end='\r')
            
            # Ubaci podatke u tabelu odmah nakon preuzimanja batcha
            if items:
                sample = items[0]
                columns = [f'"{k.replace(" ", "_").replace("-", "_")}"' for k in sample.keys()] # Quote column names
                columns.append('"_raw_json"') # Quote _raw_json
                
                placeholders = ','.join(['?' for _ in columns])
                columns_str = ','.join(columns)
                
                sql = f"INSERT OR REPLACE INTO \"{endpoint}\" ({columns_str}) VALUES ({placeholders})" # Quote table name
                
                inserted_batch = 0
                for record in items:
                    values = []
                    for k in sample.keys():
                        value = record.get(k)
                        if isinstance(value, (dict, list)):
                            values.append(json.dumps(value, ensure_ascii=False))
                        else:
                            values.append(value)
                    values.append(json.dumps(record, ensure_ascii=False)) # _raw_json
                    
                    try:
                        cursor.execute(sql, values)
                        inserted_batch += 1
                    except Exception as e:
                        print(f"\n  Greška pri insertovanju batcha: {e}")
                
                conn.commit()
                
                # Get actual count from DB after insertion
                actual_db_count = 0
                try:
                    cursor.execute(f"SELECT COUNT(*) FROM \"{endpoint}\"") # Quote table name
                    actual_db_count = cursor.fetchone()[0]
                except sqlite3.OperationalError:
                    pass # Table might not exist if there was an error during creation
                
                # Ažuriraj metadata nakon svakog batcha
                cursor.execute("""
                    INSERT OR REPLACE INTO _sync_metadata 
                    (endpoint, last_sync, records_count, total_records, last_error)
                    VALUES (?, ?, ?, ?, ?)
                """, (endpoint, datetime.now().isoformat(), actual_db_count, total_records_api, None))
                conn.commit()

            if len(items) < 1000: # Ako je manje od $top, znači da smo došli do kraja
                break
            
            skip += 1000
            time.sleep(0.3)
            
        except Exception as e:
            error_message = f"Greška: {e}"
            print(f"\n  ✗ {error_message}")
            # Update metadata with error
            cursor.execute("""
                INSERT OR REPLACE INTO _sync_metadata 
                (endpoint, last_sync, records_count, total_records, last_error)
                VALUES (?, ?, ?, ?, ?)
            """, (endpoint, datetime.now().isoformat(), local_db_count_at_start + current_fetched_in_session, total_records_api, error_message))
            conn.commit()
            break
    
    # Finalni update metadata nakon završetka endpointa
    final_records_count = 0
    try:
        cursor.execute(f"SELECT COUNT(*) FROM \"{endpoint}\"") # Quote table name
        final_records_count = cursor.fetchone()[0]
    except sqlite3.OperationalError:
        # Tabela možda ne postoji ako je došlo do greške pri kreiranju
        pass

    print(f"\nPreuzeto {final_records_count} zapisa za {endpoint}")
    cursor.execute("""
        INSERT OR REPLACE INTO _sync_metadata 
        (endpoint, last_sync, records_count, total_records, last_error)
        VALUES (?, ?, ?, ?, ?)
    """, (endpoint, datetime.now().isoformat(), final_records_count, total_records_api, None))
    conn.commit()
    
    conn.close()

if __name__ == "__main__":
    print("="*60)
    print("EJN SYNC - " + datetime.now().isoformat())
    print("="*60)
    
    for endpoint in ENDPOINTS:
        try:
            sync_endpoint(endpoint)
        except Exception as e:
            print(f"GREŠKA sa {endpoint}: {e}")
    
    print("="*60)
    print("Sinhronizacija završena!")
    print("="*60)
