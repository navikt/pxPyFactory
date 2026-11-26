'''
META input:
- CS;HIERARCHY;;hierarchie_level_1,hierarchie_level_2,hierarchie_level_3, ...

Values:
- Unike verdier i alle kolonner (på alle nivåer) som skal være med i hierarkiet
    - Dvs. union av values_dict for kolonnene

Codes:
- usikker på om denne er nødvendig
- refererer nok til values 
- Kan være en kombinasjon av verdiene i kolonnene som er med i hierarkiet
- values bør ant bli laget samtidig, og være verdien i 

Hvordan generere hierarkiet:
- lag en tabell over unike kombinasjoner av verdier i kolonnene som er med i hierarkiet
- lag alle relasjoner mellom verdiene i kolonnene som er med i hierarkiet
- gå gjennom hver rad (kanskje samtidig som values_dict blir laget)
- kun legg siste nivå av hierarkiet i values_dict - de andre kolonnene fjernes

-- eller --

- hvis en av verdiene i en av kolonnene som er inkludert i hierarkiet ikke finnes, legg den til
- hvis forholdet mellom verdiene i kolonnene som er inkludert i hierarkiet ikke finnes, legg det til

HIERARCHIES("Geografi")=

"NO":"03",
"NO":"32",
"03":"0301",
"32":"3201",
"32":"3203";

HIERARCHYLEVELS("Geografi")=3;
# regnes ut fra antall kolonner som er med i hierarkiet

HIERARCHYNAMES("Geografi")=
# hentes fra CR
"Land",
"Fylke",
"Kommune";

HIERARCHYLEVELSOPEN("Geografi")=1;
# hardkodes til 1 i første omgang
'''

