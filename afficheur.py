import os
from kafka import KafkaConsumer

# On initialise l'affichage avec des zéros
compteurs = {
    'mathmoun': 0, 
    'egalisation': 0, 
    'contrat': 0
}

# Configuration du Consumer
consumer = KafkaConsumer(
    'mathmoun', 'egalisation', 'contrat',
    bootstrap_servers=['localhost:9092'],
    group_id='afficheur-ecran-v2', # J'ai changé le nom du groupe pour qu'il reparte à neuf proprement
    auto_offset_reset='earliest',
    value_deserializer=lambda x: x.decode('utf-8')
)

def mettre_a_jour_ecran():
    os.system('cls')
    print("==============================")
    print("      ÉCRAN D'AFFICHAGE       ")
    print("==============================")
    print(f"1 - Mathmoun    : {compteurs['mathmoun']}")
    print(f"2 - Egalisation : {compteurs['egalisation']}")
    print(f"3 - Contrat     : {compteurs['contrat']}")
    print("==============================")
    print("\n(En attente de nouveaux tickets...)")

print("Démarrage de l'afficheur...")

# Boucle d'écoute infinie
for msg in consumer:
    topic = msg.topic
    valeur = msg.value
    
    if valeur == "0":
        compteurs[topic] = 0
    elif "Ticket numero" in valeur:
        # La machine à tickets a ajouté quelqu'un
        numero = int(valeur.replace("Ticket numero ", ""))
        compteurs[topic] = numero
    elif valeur == "DECREMENT":
        # Le guichet a appelé quelqu'un, on enlève 1 de la file d'attente
        if compteurs[topic] > 0:
            compteurs[topic] -= 1
        
    mettre_a_jour_ecran()