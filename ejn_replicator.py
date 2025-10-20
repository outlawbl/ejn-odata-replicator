#!/usr/bin/env python3
"""
EJN OData API Database Replicator
Automatski generiše bazu podataka i ETL pipeline za replikaciju javnih nabavki
"""

import requests
import json
import sqlite3
from typing import Dict, List, Any, Optional
from datetime import datetime
import time
from pathlib import Path
import xml.etree.ElementTree as ET

class EJNODataReplicator:
    def __init__(self, api_base: str = "https://open.ejn.gov.ba", db_path: str = "ejn_data.db"):
        self.api_base = api_base
        self.db_path = db_path
        self.metadata = None
        self.conn = None
        self.entity_sets = {}
        
    def fetch_odata_metadata(self):
        """Preuzima OData $metadata"""
        print("Preuzimam OData metadata...")
        
        try:
            # OData metadata endpoint
            url = f"{self.api_base}/$metadata"
            response = requests.get(url, timeout=30)
            
            if response.status_code == 200:
                self.metadata = response.text
                print(f"✓ Uspješno preuzet metadata")
                return True
            else:
                print(f"✗ Greška: {response.status_code}")
                
        except Exception as e:
            print(f"✗ Greška pri preuzimanju metadataa: {e}")
        
        return False
    
    def parse_odata_metadata(self):
        """Parsira OData metadata XML i ekstraktuje EntitySets"""
        if not self.metadata:
            return False
        
        print("\nParsiram OData metadata...")
        
        try:
            # Parse XML
            root = ET.fromstring(self.metadata)
            
            # OData namespaces
            namespaces = {
                'edmx': 'http://docs.oasis-open.org/odata/ns/edmx',
                'edm': 'http://docs.oasis-open.org/odata/ns/edm'
            }
            
            # Pronađi sve EntityType definicije
            entity_types = {}
            for schema in root.findall('.//edm:Schema', namespaces):
                for entity_type in schema.findall('edm:EntityType', namespaces):
                    name = entity_type.get('Name')
                    properties = []
                    
                    for prop in entity_type.findall('edm:Property', namespaces):
                        properties.append({
                            'name': prop.get('Name'),
                            'type': prop.get('Type'),
                            'nullable': prop.get('Nullable', 'true') == 'true'
                        })
                    
                    entity_types[name] = properties
            
            # Pronađi EntityContainer i EntitySets
            for container in root.findall('.//edm:EntityContainer', namespaces):
                for entity_set in container.findall('edm:EntitySet', namespaces):
                    set_name = entity_set.get('Name')
                    entity_type = entity_set.get('EntityType')
                    
                    # Izvuci tip iz namespace (npr. "EJN.Model.Announcement" -> "Announcement")
                    type_name = entity_type.split('.')[-1] if entity_type else set_name
                    
                    if type_name in entity_types:
                        self.entity_sets[set_name] = {
                            'properties': entity_types[type_name],
                            'entity_type': type_name
                        }
                        print(f"  ✓ Pronađen EntitySet: {set_name} ({type_name})")
            
            print(f"\n✓ Pronađeno {len(self.entity_sets)} EntitySets")
            return True
            
        except Exception as e:
            print(f"✗ Greška pri parsiranju: {e}")
            return False
    
    def discover_endpoints_manually(self):
        """Pokušava da otkrije dostupne endpoints kroz trial & error"""
        print("\nPokušavam da otkrijem dostupne endpoints...")
        
        # Česta imena za javne nabavke
        common_endpoints = [
            'AnnouncementAnnualNotices',
            'Announcements',
            'Contracts',
            'Organizations',
            'Procurements',
            'Tenders',
            'Notices',
            'Awards',
            'Suppliers',
            'ContractingAuthorities'
        ]
        
        discovered = {}
        
        for endpoint in common_endpoints:
            try:
                url = f"{self.api_base}/{endpoint}"
                params = {
                    'ietfTag': 'bs-latn-ba',
                    '$top': 1  # Samo jedan red za test
                }
                headers = {
                    'accept': 'application/json;odata.metadata=minimal;odata.streaming=true'
                }
                
                response = requests.get(url, params=params, headers=headers, timeout=10)
                
                if response.status_code == 200:
                    data = response.json()
                    
                    # OData obično vraća {'value': [...]}
                    if 'value' in data and len(data['value']) > 0:
                        sample = data['value'][0]
                        properties = [{'name': k, 'type': type(v).__name__} for k, v in sample.items()]
                        
                        discovered[endpoint] = {
                            'properties': properties,
                            'sample': sample
                        }
                        print(f"  ✓ {endpoint} - {len(properties)} kolona")
                
            except Exception as e:
                pass
        
        if discovered:
            self.entity_sets = discovered
            print(f"\n✓ Otkriveno {len(discovered)} dostupnih endpoints")
            return True
        
        return False
    
    def map_odata_type_to_sql(self, odata_type: str) -> str:
        """Mapira OData tipove u SQLite tipove"""
        type_mapping = {
            'Edm.String': 'TEXT',
            'Edm.Int32': 'INTEGER',
            'Edm.Int64': 'INTEGER',
            'Edm.Decimal': 'REAL',
            'Edm.Double': 'REAL',
            'Edm.Boolean': 'INTEGER',
            'Edm.DateTime': 'TEXT',
            'Edm.DateTimeOffset': 'TEXT',
            'Edm.Date': 'TEXT',
            'Edm.Guid': 'TEXT',
            'str': 'TEXT',
            'int': 'INTEGER',
            'float': 'REAL',
            'bool': 'INTEGER',
            'dict': 'TEXT',
            'list': 'TEXT'
        }
        
        return type_mapping.get(odata_type, 'TEXT')
    
    def generate_table_from_entity(self, table_name: str, entity_info: Dict) -> str:
        """Generiše CREATE TABLE SQL iz entity definicije"""
        properties = entity_info.get('properties', [])
        
        if not properties:
            return None
        
        columns = []
        columns.append("_id INTEGER PRIMARY KEY AUTOINCREMENT")
        
        for prop in properties:
            prop_name = prop['name']
            prop_type = prop.get('type', 'TEXT')
            sql_type = self.map_odata_type_to_sql(prop_type)
            
            # Sanitize column name
            safe_name = prop_name.replace(' ', '_').replace('-', '_')
            columns.append(f'"{safe_name}" {sql_type}')
        
        # Metadata kolone
        columns.extend([
            "_created_at TEXT DEFAULT CURRENT_TIMESTAMP",
            "_updated_at TEXT DEFAULT CURRENT_TIMESTAMP",
            "_raw_json TEXT"
        ])
        
        sql = f"CREATE TABLE IF NOT EXISTS {table_name} (\n  "
        sql += ",\n  ".join(columns)
        sql += "\n);"
        
        return sql
    
    def create_database_schema(self):
        """Kreira bazu podataka i sve tabele"""
        print("\n" + "="*60)
        print("KREIRANJE BAZE PODATAKA")
        print("="*60)
        
        self.conn = sqlite3.connect(self.db_path)
        cursor = self.conn.cursor()
        
        sql_statements = []
        
        for entity_set, info in self.entity_sets.items():
            sql = self.generate_table_from_entity(entity_set, info)
            
            if sql:
                print(f"\nKreiram tabelu: {entity_set}")
                print(f"  Kolona: {len(info['properties'])}")
                
                print(f"  SQL: {sql[:200]}...")
                cursor.execute(sql)
                sql_statements.append((entity_set, sql))
        
        # Meta tabela za tracking
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS _sync_metadata (
                endpoint TEXT PRIMARY KEY,
                last_sync TEXT,
                records_count INTEGER,
                last_error TEXT,
                total_records INTEGER
            )
        """)
        
        self.conn.commit()
        print("\n✓ Baza podataka kreirana uspješno!")
        
        # Sačuvaj SQL skripte
        self.export_sql_scripts(sql_statements)
    
    def export_sql_scripts(self, sql_statements: List):
        """Eksportuje SQL skripte u fajl"""
        sql_file = Path("ejn_schema.sql")
        
        with open(sql_file, 'w', encoding='utf-8') as f:
            f.write("-- EJN OData Database Schema\n")
            f.write(f"-- Generated: {datetime.now().isoformat()}\n")
            f.write(f"-- Base URL: {self.api_base}\n\n")
            
            for table_name, sql in sql_statements:
                f.write(f"-- EntitySet: {table_name}\n")
                f.write(f"{sql}\n\n")
            
            # Meta tabela
            f.write("-- Sync metadata table\n")
            f.write("""CREATE TABLE IF NOT EXISTS _sync_metadata (
    endpoint TEXT PRIMARY KEY,
    last_sync TEXT,
    records_count INTEGER,
    last_error TEXT,
    total_records INTEGER
);\n""")
        
        print(f"✓ SQL skripta sačuvana: {sql_file}")
    
    def fetch_odata_endpoint(self, endpoint: str, params: Dict = None) -> List[Dict]:
        """Preuzima podatke sa OData endpointa sa automatskim pagination"""
        url = f"{self.api_base}/{endpoint}"
        all_data = []
        skip = 0
        top = 1000
        
        if params is None:
            params = {}
        
        # Default parametri za EJN API
        params.setdefault('ietfTag', 'bs-latn-ba')
        
        headers = {
            'accept': 'application/json;odata.metadata=minimal;odata.streaming=true'
        }
        
        print(f"\n[{endpoint}] Preuzimam podatke...")
        
        while True:
            try:
                # OData pagination
                params['$top'] = top
                params['$skip'] = skip
                params['$count'] = 'true'
                
                response = requests.get(url, params=params, headers=headers, timeout=30)
                
                if response.status_code != 200:
                    print(f"  ✗ HTTP {response.status_code}: {response.text[:200]}")
                    break
                
                data = response.json()
                
                # OData format: {'@odata.count': X, 'value': [...]}
                items = data.get('value', [])
                total_count = data.get('@odata.count', 0)
                
                if not items:
                    break
                
                all_data.extend(items)
                
                print(f"  Preuzeto {len(all_data)}/{total_count} zapisa...", end='\r')
                
                # Provjeri da li ima još podataka
                if len(items) < top or len(all_data) >= total_count:
                    break
                
                skip += top
                time.sleep(0.3)  # Rate limiting
                
            except Exception as e:
                print(f"\n  ✗ Greška: {e}")
                break
        
        print(f"\n  ✓ Ukupno preuzeto: {len(all_data)} zapisa")
        return all_data
    
    def insert_data_to_table(self, table_name: str, data: List[Dict]):
        """Ubacuje podatke u tabelu"""
        if not data:
            return
        
        cursor = self.conn.cursor()
        
        # Uzmi kolone iz prvog zapisa
        sample = data[0]
        columns = [k.replace(' ', '_').replace('-', '_') for k in sample.keys()]
        columns.append('_raw_json')
        
        placeholders = ','.join(['?' for _ in columns])
        columns_str = ','.join(columns)
        
        sql = f"INSERT OR REPLACE INTO {table_name} ({columns_str}) VALUES ({placeholders})"
        
        inserted = 0
        for record in data:
            values = [record.get(k) for k in sample.keys()]
            values.append(json.dumps(record, ensure_ascii=False))
            
            try:
                cursor.execute(sql, values)
                inserted += 1
            except Exception as e:
                print(f"  ⚠ Greška pri unosu zapisa: {e}")
        
        self.conn.commit()
        print(f"  ✓ Ubačeno {inserted} zapisa u tabelu")
    
    def sync_all_endpoints(self):
        """Sinhronizuje sve endpoints"""
        print("\n" + "="*60)
        print("SINHRONIZACIJA PODATAKA")
        print("="*60)
        
        cursor = self.conn.cursor()
        
        for entity_set in self.entity_sets.keys():
            print(f"\n{'='*60}")
            print(f"EntitySet: {entity_set}")
            print('='*60)
            
            try:
                data = self.fetch_odata_endpoint(entity_set)
                
                if data:
                    self.insert_data_to_table(entity_set, data)
                    
                    # Ažuriraj metadata
                    cursor.execute("""
                        INSERT OR REPLACE INTO _sync_metadata 
                        (endpoint, last_sync, records_count, total_records)
                        VALUES (?, ?, ?, ?)
                    """, (entity_set, datetime.now().isoformat(), len(data), len(data)))
                    self.conn.commit()
                else:
                    print(f"  ⚠ Nema podataka")
                
            except Exception as e:
                print(f"  ✗ Greška: {e}")
                cursor.execute("""
                    INSERT OR REPLACE INTO _sync_metadata 
                    (endpoint, last_sync, last_error)
                    VALUES (?, ?, ?)
                """, (entity_set, datetime.now().isoformat(), str(e)))
                self.conn.commit()
    
    def generate_sync_script(self):
        """Generiše standalone sync skriptu"""
        script = f'''#!/usr/bin/env python3
"""
EJN Auto-Sync Script
Periodično ažuriranje podataka iz EJN OData API
"""

import sqlite3
import requests
import json
from datetime import datetime
import time

API_BASE = "{self.api_base}"
DB_PATH = "{self.db_path}"

ENDPOINTS = {list(self.entity_sets.keys())}

def sync_endpoint(endpoint):
    """Sinhronizuje jedan endpoint"""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    url = f"{{API_BASE}}/{{endpoint}}"
    all_data = []
    skip = 0
    
    headers = {{
        'accept': 'application/json;odata.metadata=minimal;odata.streaming=true'
    }}
    
    print(f"Sinhronizujem {{endpoint}}...")
    
    while True:
        try:
            params = {{
                'ietfTag': 'bs-latn-ba',
                '$top': 100,
                '$skip': skip,
                '$count': 'true'
            }}
            
            response = requests.get(url, params=params, headers=headers, timeout=30)
            
            if response.status_code != 200:
                break
            
            data = response.json()
            items = data.get('value', [])
            
            if not items:
                break
            
            all_data.extend(items)
            
            if len(items) < 100:
                break
            
            skip += 100
            time.sleep(0.3)
            
        except Exception as e:
            print(f"Greška: {{e}}")
            break
    
    if all_data:
        print(f"Preuzeto {{len(all_data)}} zapisa")
        
        # Ubaci podatke u tabelu
        sample = all_data[0]
        columns = [k.replace(' ', '_').replace('-', '_') for k in sample.keys()]
        columns.append('_raw_json')
        
        placeholders = ','.join(['?' for _ in columns])
        columns_str = ','.join(columns)
        
        sql = f"INSERT OR REPLACE INTO {{endpoint}} ({{columns_str}}) VALUES ({{placeholders}})"
        
        inserted = 0
        for record in all_data:
            values = [record.get(k) for k in sample.keys()]
            values.append(json.dumps(record, ensure_ascii=False))
            
            try:
                cursor.execute(sql, values)
                inserted += 1
            except Exception as e:
                print(f"  Greška pri insertovanju: {{e}}")
        
        conn.commit()
        print(f"  Ubačeno {{inserted}}/{{len(all_data)}} zapisa")
        
        # Update metadata
        cursor.execute("""
            INSERT OR REPLACE INTO _sync_metadata 
            (endpoint, last_sync, records_count, total_records)
            VALUES (?, ?, ?, ?)
        """, (endpoint, datetime.now().isoformat(), inserted, len(all_data)))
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
            print(f"GREŠKA sa {{endpoint}}: {{e}}")
    
    print("="*60)
    print("Sinhronizacija završena!")
    print("="*60)
'''
        
        with open('sync_ejn.py', 'w', encoding='utf-8') as f:
            f.write(script)
        
        # Make executable on Unix systems
        try:
            import os
            os.chmod('sync_ejn.py', 0o755)
        except:
            pass
        
        print("✓ Sync skripta generisana: sync_ejn.py")
    
    def print_summary(self):
        """Prikazuje summary kreiranih tabela"""
        print("\n" + "="*60)
        print("PREGLED TABELA")
        print("="*60)
        
        cursor = self.conn.cursor()
        
        for entity_set in self.entity_sets.keys():
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {entity_set}")
                count = cursor.fetchone()[0]
                print(f"  {entity_set}: {count} zapisa")
            except:
                print(f"  {entity_set}: tabela kreirana, nema podataka")
    
    def close(self):
        """Zatvara konekciju"""
        if self.conn:
            self.conn.close()


def main():
    print("="*60)
    print("EJN ODATA API DATABASE REPLICATOR")
    print("="*60)
    print(f"Target: https://open.ejn.gov.ba")
    print("="*60)
    
    replicator = EJNODataReplicator()
    
    # Korak 1: Pokušaj sa metadata
    print("\n[1/4] Preuzimanje metadata...")
    if replicator.fetch_odata_metadata():
        if not replicator.parse_odata_metadata():
            print("⚠ Parsiranje metadata neuspješno, koristim discovery...")
            replicator.discover_endpoints_manually()
    else:
        print("⚠ Metadata nedostupan, koristim endpoint discovery...")
        if not replicator.discover_endpoints_manually():
            print("✗ Nije moguće otkriti endpoints. Izlazim...")
            return
    
    if not replicator.entity_sets:
        print("✗ Nije pronađen nijedan EntitySet. Izlazim...")
        return
    
    # Korak 2: Kreiraj bazu
    print("\n[2/4] Kreiranje baze podataka...")
    replicator.create_database_schema()
    
    # Korak 3: Sinhronizuj
    print("\n[3/4] Sinhronizacija podataka...")
    sync = input("\nŽelite li odmah sinhronizovati sve podatke? (y/n): ")
    if sync.lower() == 'y':
        replicator.sync_all_endpoints()
        replicator.print_summary()
    
    # Korak 4: Generiši sync skriptu
    print("\n[4/4] Generisanje sync skripte...")
    replicator.generate_sync_script()
    
    replicator.close()
    
    print("\n" + "="*60)
    print("GOTOVO!")
    print("="*60)
    print(f"📁 Baza: {replicator.db_path}")
    print(f"📄 Schema: ejn_schema.sql")
    print(f"🔄 Sync: sync_ejn.py")
    print("\n💡 Za periodično ažuriranje:")
    print("   crontab -e")
    print("   0 2 * * * /usr/bin/python3 /path/to/sync_ejn.py")
    print("="*60)


if __name__ == "__main__":
    main()