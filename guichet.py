from kafka import KafkaProducer

# Configuration
serveur = 'localhost:9092'
topics = ['mathmoun', 'egalisation', 'contrat']

# Création du Producer (Guichet)
producer = KafkaProducer(
    bootstrap_servers=[serveur],
    client_id='guichet',
    value_serializer=lambda v: str(v).encode('utf-8')
)

# Boucle du menu interactif
while True:
    print("-" * 35)
    print(" GUICHET (Appeler un client) ")
    print("-" * 35)
    for i, topic in enumerate(topics):
        print(f"{i + 1} - Traiter un ticket pour : {topic.capitalize()}")
    print("0 - Quitter")
    
    choix = input("\nVotre choix : ")
    
    if choix == '0':
        print("Fermeture du guichet.")
        break
        
    try:
        index = int(choix) - 1
        if 0 <= index < len(topics):
            topic_choisi = topics[index]
            
            # On envoie l'ordre de décrémentation à l'afficheur
            producer.send(topic_choisi, value="DECREMENT")
            producer.flush() 
            
            print(f"\n=> APPEL RÉUSSI : -1 dans la file d'attente {topic_choisi.upper()}\n")
        else:
            print("\n=> ERREUR : Choix invalide.\n")
    except ValueError:
        print("\n=> ERREUR : Veuillez entrer un chiffre.\n")