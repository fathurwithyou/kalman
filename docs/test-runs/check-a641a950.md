kubectl -n labsense exec deployment/chaos -- python -m chaos a641a950 
| case | pass | detail |
|---|---|---|
| baseline | PASS | sent=166842 archived=166842 stored(readings+dlq)=164842 lag=0.0 windows_with_features=27583/27583 model_served=True |
| C01 | PASS | targets=[29] first_alert=2004-03-18 09:45:00 others=[] caused_by_case=[] precision=1.00 faulty_before=[16, 17, 35] |
| C02 | PASS | targets=[48] first_alert=None others=[] caused_by_case=[] precision=nan faulty_before=[17, 19, 35] |
| C03 | PASS | targets=[45] first_alert=2004-03-18 16:00:00 others=[6, 16, 17] caused_by_case=[] precision=0.29 faulty_before=[19, 35] |
| C04 | PASS | noisy_readings=6783 alerts=0 caused_by_case=[] faulty_before=[6, 16, 17, 19, 35, 45] |
| C05 | PASS | drifted=['temp_range', 'temp_std', 'hum_mean', 'temp_mean', 'volt_mean'] gated=['v6:archived', 'v5:archived'] alerts=12 caused_by_case=0 faulty_before=[6, 16, 17, 19, 35, 38] |
| C06 | PASS | stopped=[21, 22] neighbours=[18, 19, 20, 23, 24, 25] alerted=[] caused_by_case=[] faulty_before=[6, 16, 17, 19, 35] |
| C07 | PASS | corrupted=182 in_dlq=182 by_rule={'R4': 47, 'R1': 36, 'R3': 52, 'R2': 47} ingest_alive=True |
| C08 | PASS | resent=2000 stored_as_new_rows=0 |
| C09 | PASS | late=703 arrived=703 windows=613/613 differing_features=0 |
