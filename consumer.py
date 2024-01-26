# En résumé, ce script écoute en continu la file d'attente RabbitMQ ('site_check_queue') et traite de manière asynchrone les messages reçus en appelant la fonction process_site. 
# Cela permet de mettre à jour les informations des sites dans la base de données en fonction des résultats des vérifications de liens et d'indexation Google.


import pika
import json
import asyncio
from aiohttp import ClientSession
from app import app, check_link_presence_and_follow_status_async, check_google_indexation  # Importez l'instance de l'application Flask
from models import db, Website
from datetime import datetime

async def process_site(data):
    with app.app_context():  # Créez un contexte d'application
        async with ClientSession() as session:
            # Extrait les informations du site du message
            url = data["url"]
            link_to_check = data["link_to_check"]
            anchor_text = data["anchor_text"]

            # Appeler vos fonctions asynchrones
            link_data = await check_link_presence_and_follow_status_async(session, url, link_to_check, anchor_text)
            index_status = await check_google_indexation(session, url)

            # Décomposer les données de link_data
            link_present, anchor_present, follow_status = link_data

            # Mettre à jour les informations du site dans la base de données
            site = Website.query.filter_by(url=url).first()
            if site:
                site.link_status = "Lien présent" if link_present else "URL non présente"
                site.link_follow_status = follow_status if link_present else None
                site.anchor_status = "Ancre présente" if anchor_present else "Ancre manquante"
                site.google_index_status = index_status
                site.last_checked = datetime.utcnow()
                db.session.commit()

            await asyncio.sleep(1)  # Petite pause pour éviter la surcharge

def callback(ch, method, properties, body):
    data = json.loads(body)
    asyncio.run(process_site(data))

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='site_check_queue')

channel.basic_consume(queue='site_check_queue',
                      on_message_callback=callback,
                      auto_ack=True)

print(' [*] En attente de messages. Pour quitter, pressez CTRL+C')
channel.start_consuming()
