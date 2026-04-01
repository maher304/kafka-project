from kafka import KafkaProducer

# Configuration
serveur = '192.168.1.75:9092'
topics = ['mathmoun', 'egalisation', 'contrat']
compteurs = {'mathmoun': 0, 'egalisation': 0, 'contrat': 0}

# Création du Producer
producer = KafkaProducer(
    bootstrap_servers=[serveur],
    client_id='tickets',
    value_serializer=lambda v: str(v).encode('utf-8')
)

print("Initialisation des services à 0...")
for topic in topics:
    producer.send(topic, value="0")
producer.flush()
print("Initialisation terminée !\n")

# Boucle du menu interactif
while True:
    print("-" * 30)
    print(" MACHINE À TICKETS ")
    print("-" * 30)
    for i, topic in enumerate(topics):
        print(f"{i + 1} - Prendre un ticket pour : {topic.capitalize()}")
    print("0 - Quitter")
    
    choix = input("\nVotre choix : ")
    
    if choix == '0':
        print("Fermeture de la machine.")
        break
        
    try:
        index = int(choix) - 1
        if 0 <= index < len(topics):
            topic_choisi = topics[index]
            
            # Incrémenter le compteur (+1)
            compteurs[topic_choisi] += 1
            ticket_actuel = compteurs[topic_choisi]
            
            # Envoi du message à Kafka
            message = f"Ticket numero {ticket_actuel}"
            producer.send(topic_choisi, value=message)
            producer.flush() # S'assure que le message part immédiatement
            
            print(f"\n=> SUCCÈS : Ticket imprimé -> {topic_choisi.upper()} : {ticket_actuel}\n")
        else:
            print("\n=> ERREUR : Choix invalide.\n")
    except ValueError:
        print("\n=> ERREUR : Veuillez entrer un chiffre.\n")