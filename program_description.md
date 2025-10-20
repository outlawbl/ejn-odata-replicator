# EJN OData API Database Replicator

## Svrha Programa

Ovaj Python program automatski preuzima i replikuje javne nabavke iz EJN (Elektronski Javni Nabavki) OData API-ja u lokalnu SQLite bazu podataka. Program obavlja nekoliko ključnih funkcija:

## Glavne Karakteristike

1. **Automatsko Otkrivanje API Endpointa**
   - Pokušava preuzeti metadata iz OData API-ja
   - Ukoliko metadata nije dostupan, automatski otkriva moguće endpoint-e za javne nabavke
   - Podržani endpoint-i uključuju: Oglasi, Ugovori, Organizacije, Nabavke, Tenderi, Nagrade, Dobavljači

2. **Dinamičko Kreiranje Baze Podataka**
   - Automatski generiše SQLite bazu podataka (`ejn_data.db`)
   - Kreira tabele koje odgovaraju pronađenim endpoint-ima
   - Mapira OData tipove podataka u odgovarajuće SQLite tipove
   - Dodaje dodatne metadata kolone poput `_created_at`, `_updated_at`, `_raw_json`

3. **Sinhronizacija Podataka**
   - Preuzima sve dostupne zapise sa svakog endpoint-a
   - Podržava pagination za velike skupove podataka
   - Ubacuje podatke u odgovarajuće tabele
   - Čuva kompletan JSON zapis svakog elementa

4. **Generisanje Pratećih Alata**
   - Kreira `ejn_schema.sql` - SQL skriptu sa shemom baze
   - Generiše `sync_ejn.py` - samostalnu skriptu za periodično ažuriranje podataka
   - Pruža preporuke za postavljanje automatskog sinhronizovanja putem crontab-a

## Tok Rada

1. Preuzimanje metadata ili otkrivanje endpoint-a
2. Kreiranje baze podataka
3. Opciona inicijalna sinhronizacija svih podataka
4. Generisanje sync skripte za buduće ažuriranja

## Napomene

- Podržava jezik: Bosanski (bs-latn-ba)
- Implementira rate limiting za prevenciju preopterećenja API-ja
- Pruža detaljne log poruke tokom izvršavanja
- Omogućava ručni odabir inicijalne sinhronizacije

## Preporučena Upotreba

Za periodično ažuriranje podataka, preporučuje se dodavanje skripte u crontab:
```
0 2 * * * /usr/bin/python3 /path/to/sync_ejn.py
```

## Generisani Fajlovi
- `ejn_data.db`: SQLite baza podataka
- `ejn_schema.sql`: SQL skripta šeme baze
- `sync_ejn.py`: Samostalna skripta za sinhronizaciju