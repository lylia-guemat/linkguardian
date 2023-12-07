from flask import Flask, render_template, request, redirect, url_for, flash
from flask_login import login_user, logout_user, current_user, login_required
from database import db
from flask_migrate import Migrate
import requests
from models import Website
from bs4 import BeautifulSoup
from datetime import datetime
from flask_login import LoginManager, UserMixin
from flask import render_template, redirect, url_for, request, flash
from flask_login import login_user, logout_user, current_user
from flask import current_app
from models import User, db, Configuration
import pandas as pd
import aiohttp
import asyncio
from asyncio import Semaphore
from apscheduler.schedulers.background import BackgroundScheduler
from flask_login import logout_user
from requests.exceptions import RequestException
import urllib.request
import urllib.parse
from urllib.parse import urlparse
from serpapi import GoogleSearch
from flask import jsonify, request
from queue import Queue
import time
from threading import Thread
import pytz
from threading import Timer
from aiohttp import ClientSession, TCPConnector, ClientTimeout
from asyncio import Semaphore
import json
from flask import jsonify
from sqlalchemy import func
from collections import defaultdict
import pika

SECONDS_BETWEEN_REQUESTS = 60 / 24 

# Constantes pour les limitations de l'API
SEMAPHORE_BABBAR = Semaphore(10)  # Exemple: 10 requêtes simultanées max pour Babbar
SEMAPHORE_YOURTEXTGURU = Semaphore(2)  # Exemple: 2 requêtes simultanées max pour YourTextGuru

# Session aiohttp avec un timeout global
AIOHTTP_TIMEOUT = ClientTimeout(total=30)




app = Flask(__name__)
app.secret_key = 'dfsdfsdfdfsdfsdfsdfsdfsdfsdfsdffsd'  # Remplacez ceci par une clé secrète réelle
app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///site.db'
db.init_app(app)
migrate = Migrate(app, db)
login_manager = LoginManager()
login_manager.login_view = 'login'  # Le nom de la fonction de vue de connexion
login_manager.init_app(app)





@app.route('/update-platform-name', methods=['POST'])
def update_platform_name():
    data = request.json
    site = Website.query.get(data['siteId'])
    if site:
        site.platform_name = data['platformName']
        db.session.commit()
        return jsonify({"message": "Mise à jour réussie"})
    return jsonify({"message": "Site non trouvé"}), 404



# Fonctions asynchrones pour la vérification des liens
async def fetch_status(session, url):
    try:
        async with session.get(url, timeout=10) as response:
            return url, response.status
    except asyncio.TimeoutError:
        return url, 'Timeout'
    except aiohttp.ClientError as e:
        return url, f'Erreur Client: {e}'
    except Exception as e:  # Pour d'autres types d'erreurs
        return url, f'Erreur Générale: {e}'
    
async def check_websites(websites, max_concurrent_tasks=50):
    semaphore = Semaphore(max_concurrent_tasks)
    timeout = aiohttp.ClientTimeout(total=30)  # 30 secondes pour l'ensemble de la requête

    async def fetch_with_limit(url):
        async with semaphore:
            return await fetch_status(session, url)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        tasks = [fetch_with_limit(site.url) for site in websites]
        print("URLs à vérifier:", [site.url for site in websites])
        results = await asyncio.gather(*tasks)
        return results

async def fetch_with_retry(session, url, max_retries=3):
    for attempt in range(max_retries):
        try:
            async with session.get(url, timeout=10) as response:
                return url, response.status
        except (asyncio.TimeoutError, aiohttp.ClientError):
            if attempt < max_retries - 1:
                await asyncio.sleep(2)  # Attente avant de réessayer
                continue
            else:
                return url, 'Échec après plusieurs tentatives'
            
def update_website_data(url_to_check, data):
    site = Website.query.filter_by(url=url_to_check).first()
    if site:
        # Assurez-vous que les clés utilisées ici correspondent exactement à celles fournies par l'API Babbar
        site.page_value = data.get('pageValue', 0)
        site.page_trust = data.get('pageTrust', 0)
        site.bas = data.get('babbarAuthorityScore', 0)
        site.backlinks_external = data.get('backlinksExternal', 0)
        site.num_outlinks_ext = data.get('numOutLinksExt', 0)
        
        # Sauvegarder les changements dans la base de données
        db.session.commit()
        # Rafraîchissement de l'instance site
        db.session.refresh(site)
        print(f"Données mises à jour avec succès pour {url_to_check}")
    else:
        print(f"Aucun site trouvé pour l'URL {url_to_check}")

def update_website_statuses(results):
    for url, status in results:
        website = Website.query.filter_by(url=url).first()
        if website:
            website.status_code = status
            db.session.commit()

# Créez une file d'attente qui sera utilisée pour stocker les demandes d'API
url_queue = Queue()
#Api babbar.tech
def fetch_url_data(url_to_check, async_mode=True):
    payload = {"url": url_to_check}
    headers = {
        "Content-Type": "application/json",
        "Authorization": "Bearer lrU6gM7ev17v45DTS45dqznlEVvoapsNIotq5aQMeusGOtemdrWlqcpkIIMv"
    }
    
    try:
        response = requests.post('https://www.babbar.tech/api/url/overview/main', json=payload, headers=headers)
        print(f"Statut de la réponse de l'API : {response.status_code}")
        
        if response.status_code == 200:
            print("Raw response content:", response.text)
            try:
                data = response.json()
                print(f"Données reçues de l'API pour {url_to_check}: {data}")
                update_website_data(url_to_check, data)
                db.session.commit()
                site = Website.query.filter_by(url=url_to_check).first()
                db.session.refresh(site)
            except ValueError:
                print(f"La réponse ne contient pas de JSON valide: {response.text}")
        else:
            print(f"Échec de la récupération des données pour {url_to_check} : {response.status_code}")
            print("Response text:", response.text)
            if not async_mode:
                time.sleep(SECONDS_BETWEEN_REQUESTS)
    except requests.exceptions.RequestException as e:
        print(f"Erreur de requête pour {url_to_check} : {e}")
        if not async_mode:
            time.sleep(SECONDS_BETWEEN_REQUESTS)
    
    if async_mode:
        time.sleep(SECONDS_BETWEEN_REQUESTS)




def perform_check_status(site_id):
    site = Website.query.get(site_id)
    if site:
        try:
            response = requests.get(site.url, allow_redirects=True)
            site.status_code = response.status_code

            # Définir html_content avec le contenu de la réponse
            html_content = response.content
            # Utiliser la nouvelle fonction pour vérifier la présence du lien et son statut Follow/Nofollow
            link_present, follow_status = check_link_presence_and_follow_status(html_content, site.link_to_check)
            anchor_present = check_anchor_presence(response.content, site.anchor_text)

            site.link_status = "Lien présent" if link_present else "Lien absent"
            site.anchor_status = "Ancre présente" if anchor_present else "Ancre absente"
            site.link_follow_status = follow_status if link_present else None
            site.last_checked = datetime.utcnow()
             # Vérification d'indexation Google via SERPAPI
            params = {
                "engine": "google",
                "q": f"site:{site.url}",
                "location": "France",
                "api_key": "2d616e924f3b0d90bdcecdae5de3ab32605022360f9598b9c6d25e5a0ed80db5"
            }
            search = GoogleSearch(params)
            results = search.get_dict()
            organic_results = results.get("organic_results", [])
            site.google_index_status = "Indexé !" if any(site.url in result.get("link", "") for result in organic_results) else "Non indexé"
            db.session.commit()
        except RequestException as e:
            site.status_code = None
            site.link_status = "Erreur de vérification"
            site.anchor_status = "Erreur de vérification"
            site.last_checked = datetime.utcnow()
            # Maintenant, nous mettons également à jour les données de Babbar
            fetch_url_data(site.url, async_mode=False)
            db.session.commit()


@login_manager.user_loader
def load_user(user_id):
    return db.session.get(User, int(user_id))


@app.route('/signup', methods=['GET', 'POST'])
def signup():
    if current_user.is_authenticated:
        return redirect(url_for('index'))

    if request.method == 'POST':
        username = request.form.get('username')
        password = request.form.get('password')

        user = User.query.filter_by(username=username).first()
        if user:
            flash('Ce nom d’utilisateur existe déjà.')
            return redirect(url_for('signup'))

        new_user = User(username=username)
        new_user.set_password(password)
        db.session.add(new_user)
        db.session.commit()

        flash('Inscription réussie.')
        return redirect(url_for('login'))

    return render_template('signup.html')
async def check_and_update_website_data(session, website):
    async with SEMAPHORE_BABBAR:  # Utilisation du sémaphore pour Babbar
        # Ici, vous feriez votre appel à l'API Babbar avec aiohttp
        try:
            response = await session.post(
                'https://www.babbar.tech/api/url/overview/main',
                json={"url": website.url},
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer lrU6gM7ev17v45DTS45dqznlEVvoapsNIotq5aQMeusGOtemdrWlqcpkIIMv"
                }
            )
            if response.status == 200:
                data = await response.json()
                # Mise à jour des données de Babbar dans l'objet website
                website.page_value = data.get('pageValue', 0)
                website.page_trust = data.get('pageTrust', 0)
                website.bas = data.get('babbarAuthorityScore', 0)
                website.backlinks_external = data.get('backlinksExternal', 0)
                website.num_outlinks_ext = data.get('numOutLinksExt', 0)
                # Vous devez ensuite commettre ces modifications dans la base de données
            else:
                # Gestion des erreurs si l'API ne répond pas comme prévu
                print(f"Erreur avec l'API Babbar pour le site {website.url}: {response.status}")
        except Exception as e:
            # Gestion des exceptions globales
            print(f"Erreur lors de l'appel à l'API Babbar pour le site {website.url}: {e}")

    # Ici, vous vérifiez la présence du lien et de l'ancre
    # Cette partie du code serait similaire à ce que vous avez déjà pour les fonctions synchrones
    # mais adaptée pour utiliser aiohttp et asynchrone
    try:
        response = await session.get(website.url)
        if response.status == 200:
            content = await response.text()
            soup = BeautifulSoup(content, 'html.parser')
            link_present = any(link['href'] == website.link_to_check for link in soup.find_all('a', href=True))
            anchor_present = any(website.anchor_text in link.text for link in soup.find_all('a'))
            # Mise à jour des statuts du lien et de l'ancre
            website.link_status = "Lien présent" if link_present else "Lien absent"
            website.anchor_status = "Ancre présente" if anchor_present else "Ancre absente"
        else:
            # Gestion des erreurs de réponse HTTP
            print(f"Erreur de réponse HTTP pour le site {website.url}: {response.status}")
    except Exception as e:
        # Gestion des exceptions lors de la récupération de la page
        print(f"Erreur lors de la récupération du site {website.url}: {e}")

    # Ne pas oublier de commettre les changements à la fin
    asyncio.get_event_loop().run_in_executor(None, db.session.commit)


@app.route('/login', methods=['GET', 'POST'])
def login():
    if current_user.is_authenticated:
        return redirect(url_for('index'))

    if request.method == 'POST':
        username = request.form.get('username')
        password = request.form.get('password')

        user = User.query.filter_by(username=username).first()
        if user and user.check_password(password):
            login_user(user)
            next_page = request.args.get('next')
            return redirect(next_page) if next_page else redirect(url_for('index'))

        flash('Nom d’utilisateur ou mot de passe incorrect.')

    return render_template('login.html')

#Function pour récupérer les liens si follow ou nofollow
def check_link_presence_and_follow_status(html_content, link_to_check):
    soup = BeautifulSoup(html_content, 'html.parser')
    parsed_url = urlparse(link_to_check)
    slug = parsed_url.path

    for link in soup.find_all('a', href=True):
        href = link['href']
        parsed_href = urlparse(href)
        href_slug = parsed_href.path

        # Vérifie si le lien correspond à l'URL complète ou juste au slug
        if href == link_to_check or href_slug == slug:
            follow_status = 'follow' if 'rel' not in link.attrs or 'nofollow' not in link['rel'] else 'nofollow'
            return True, follow_status

    return False, None

async def check_link_presence_and_follow_status_async(session, url, link_to_check, anchor_text):
    try:
        async with session.get(url, allow_redirects=True) as response:
            if response.status == 200:
                content = await response.text()
                soup = BeautifulSoup(content, 'html.parser')
                parsed_url = urlparse(link_to_check)
                slug = parsed_url.path

                link_present = False
                follow_status = None
                for link in soup.find_all('a', href=True):
                    href = link['href']
                    parsed_href = urlparse(href)
                    href_slug = parsed_href.path

                    # Vérifie si le lien correspond à l'URL complète ou juste au slug
                    if href == link_to_check or href_slug == slug:
                        link_present = True
                        follow_status = 'follow' if 'rel' not in link.attrs or 'nofollow' not in link['rel'] else 'nofollow'
                        break  # Sortie de la boucle dès qu'un lien correspondant est trouvé

                anchor_present = any(anchor_text in link.text for link in soup.find_all('a'))
                return link_present, anchor_present, follow_status
            else:
                return False, False, None
    except Exception as e:
        # Gérer l'exception
        return False, False, None




@app.route('/add_site', methods=['POST'])
def add_site():
    url = request.form.get('url')
    tag = request.form.get('tag').lower()
    link_to_check = request.form.get('link_to_check')
    anchor_text = request.form.get('anchor_text')
    source_plateforme = request.form.get('source_plateforme')

    if url:
        # Effectuez une requête HTTP pour obtenir le contenu HTML de l'URL
        try:
            response = requests.get(url)
            response.raise_for_status()  # Cela va lever une exception pour les codes de statut 4xx/5xx
            html_content = response.text

            
            # Vérifiez la présence de l'URL et de l'ancre
            link_present = check_link_presence(html_content, link_to_check)
            anchor_present = check_anchor_presence(html_content, anchor_text)
            # Vérifiez si le lien est en dofollow ou nofollow
            link_present, follow_status = check_link_presence_and_follow_status(html_content, link_to_check)
            
            # Créez l'objet du site avec toutes les informations vérifiées
            new_site = Website(
                url=url, tag=tag, link_to_check=link_to_check, anchor_text=anchor_text,
                source_plateforme=source_plateforme, user_id=current_user.id,
                link_status="Lien présent" if link_present else "Lien absent",
                anchor_status="Ancre présente" if anchor_present else "Ancre absente",
                link_follow_status=follow_status if link_present else None
                

            )
            db.session.add(new_site)
            db.session.commit()

            # Maintenant que nous avons un ID pour le site, vérifiez son statut
            perform_check_status(new_site.id)

        except requests.RequestException as e:
            flash(f'Une erreur est survenue lors de la vérification de l\'URL : {e}', 'danger')

    return redirect(url_for('index'))









@app.route('/')
@login_required  # Ce décorateur protège la route
def index():
    sort_by = request.args.get('sort', 'url')
    filter_status = request.args.get('status')
    filter_tag = request.args.get('tag')

    # Liste des champs valides pour le tri
    valid_sort_fields = ['url', 'status_code', 'tag', 'link_to_check', 'anchor_text']

    # Utilisez la valeur par défaut si le champ de tri n'est pas valide
    if sort_by not in valid_sort_fields:
        sort_by = 'url'

    # Construire la requête de base
    query = Website.query

    # Appliquer les filtres si présents
    if filter_status:
        query = query.filter_by(status_code=filter_status)
    if filter_tag:
        query = query.filter_by(tag=filter_tag)

    paris_timezone  = pytz.timezone('Europe/Paris')  # Crée une instance de timezone pour Paris
    # Récupérer les sites filtrés et triés
    sites = Website.query.filter_by(user_id=current_user.id).all()
    for site in sites:
        db.session.refresh(site)
        if site.last_checked:
            # Convertit last_checked en heure de Paris
            utc_time = site.last_checked.replace(tzinfo=pytz.utc)
            local_time = utc_time.astimezone(paris_timezone)
            site.last_checked = local_time

        print(site.page_value, site.page_trust, site.bas, site.backlinks_external, site.num_outlinks_ext)
        

    return render_template('index.html', sites=sites, username=current_user.username)

@app.route('/update_babbar_data')
@login_required
def update_babbar_data():
    # Sélectionnez tous les sites sans données Babbar
    sites_to_update = Website.query.filter_by(page_value=None).all()

    for site in sites_to_update:
        fetch_url_data(site.url, async_mode=False)
        db.session.commit()  # Vous pouvez choisir de commit après chaque mise à jour ou en dehors de la boucle pour toutes les mises à jour en une fois

    return redirect(url_for('index'))



@app.route('/check_status/<int:site_id>', methods=['GET', 'POST'])
def check_status(site_id):
    site = Website.query.get(site_id)
    if site:
        perform_check_status(site.id)  # Cette fonction devrait déjà vérifier le statut du lien et l'ancre
        fetch_url_data(site.url, async_mode=False)  # Ajoutez cet appel pour mettre à jour les données Babbar
        db.session.commit()  # Sauvegardez tous les changements dans la base de données
    return redirect(url_for('index'))




def check_link_presence(html_content, link_to_check):
    soup = BeautifulSoup(html_content, 'html.parser')
    return any(link['href'] == link_to_check for link in soup.find_all('a', href=True))

def check_anchor_presence(html_content, anchor_text):
    soup = BeautifulSoup(html_content, 'html.parser')
    return any(anchor_text in link.text for link in soup.find_all('a'))

@app.route('/delete_site/<int:site_id>', methods=['POST'])
def delete_site(site_id):
    site_to_delete = Website.query.get(site_id)
    if site_to_delete:
        db.session.delete(site_to_delete)
        db.session.commit()
    return redirect(url_for('index'))

@app.template_filter('tag_color')
def tag_color(tag_name):
    colors = {
        "promovacances": "#0064DC",
        "fram": "#E31D19",
        "abcroisiere": "#FF3635",
        "partirpascher": "#679A26",
        "promocroisiere": "#0378A6"
    }
    return colors.get(tag_name.lower(), 'default_color')  # Utiliser 'default_color' comme couleur de secours

    

async def check_link_and_anchor(session, url, link_to_check, anchor_text):
    try:
        async with session.get(url, allow_redirects=True) as response:
            print(f"Réponse obtenue pour {url}: {response.status}")
            if response.status == 200:
                content = await response.text()
                print(f"Contenu récupéré pour {url}")
                print(f"Recherche du lien {link_to_check} et de l'ancre {anchor_text}")

                print(f"Contenu récupéré pour {url}")
                soup = BeautifulSoup(content, 'html.parser')

                link_present, follow_status = check_link_presence_and_follow_status(soup, link_to_check)
                print(f"Statut du lien pour {url}: {link_present}, Follow: {follow_status}")
                anchor_present = any(anchor_text in link.text for link in soup.find_all('a'))

                return link_present, anchor_present, follow_status
            else : 
                 print(f"Échec de la réponse HTTP pour {url}: {response.status}")
    except Exception as e:
        print(f"Erreur lors de la récupération de {url}: {e}")
        return False, False, None



async def fetch_url_data_async(url_to_check):
    payload = {"url": url_to_check}
    headers = {
        "Content-Type": "application/json",
        "Authorization": "Bearer lrU6gM7ev17v45DTS45dqznlEVvoapsNIotq5aQMeusGOtemdrWlqcpkIIMv"
    }
    
    async with aiohttp.ClientSession() as session:
        async with session.post('https://www.babbar.tech/api/url/overview/main', json=payload, headers=headers) as response:
            if response.status == 200:
                data = await response.json()
                update_website_data(url_to_check, data)
                db.session.commit()
                # Ici, il n'est pas nécessaire de rafraîchir l'instance car la session est committée
            else:
                print(f"Échec de la récupération des données pour {url_to_check} : {response.status}")

####################################################################################SERP API Async##############################################################################################################
async def check_google_indexation(session, url):
    query = f"site:{url}"
    params = {
        "engine": "google",
        "q": query,
        "location": "France",
        "api_key": "2d616e924f3b0d90bdcecdae5de3ab32605022360f9598b9c6d25e5a0ed80db5"
    }
    # Print avant d'envoyer la requête
    print(f"Envoi de la requête SERPAPI pour l'URL: {url}")
    try: 
        async with session.get("https://serpapi.com/search.json", params=params) as response:
            print(f"Réponse reçue de SERPAPI pour l'URL {url}: Status {response.status}")

            if response.status == 200:
                data = await response.json()
                print(f"Réponse SERPAPI pour {url}: {data}")  # Débogage: Affiche la réponse
                # Print des premiers éléments de la réponse pour le débogage
                print(f"Premières données reçues de SERPAPI pour {url}: {data['organic_results'][:1]}")
                is_indexed = "Indexé !" if any(url in result.get('link', '') for result in data.get("organic_results", [])) else "Non indexé"
                # Print du résultat d'indexation
                print(f"Résultat d'indexation pour {url}: {is_indexed}")
                return is_indexed
            else:
                # Print en cas de réponse non réussie
                print(f"Erreur de réponse de SERPAPI pour {url}: Status {response.status}")
    except Exception as e:
        print(f"Exception lors de la vérification de l'indexation pour {url}: {e}")  # Débogage: Affiche l'erreur
        is_indexed = "Non indexé"
        return is_indexed
        

##################################################################################################################################################################################################

@app.route('/check_all_sites', methods=['POST'])
@app.route('/check_all_sites', methods=['POST'])
def check_all_sites():
    print("Début de la préparation des messages pour la vérification des sites")

    # Connexion à RabbitMQ
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    channel.queue_declare(queue='site_check_queue')

    # Récupérer tous les sites
    sites = Website.query.all()
    for site in sites:
        # Préparer le message avec les détails du site
        message = json.dumps({
            "url": site.url,
            "link_to_check": site.link_to_check,
            "anchor_text": site.anchor_text,
            # Vous pouvez inclure d'autres informations si nécessaire
        })
        channel.basic_publish(exchange='',
                              routing_key='site_check_queue',
                              body=message)

    connection.close()
    print(f"Messages envoyés pour {len(sites)} sites")
    return jsonify({'success': True, 'message': 'Les sites sont en cours de vérification'})

    




# route pour l'upload de fichier excel contenant les sites à vérifier
@app.route('/import', methods=['GET', 'POST'])
def import_data():
    if request.method == 'POST':
        file = request.files['file']
        if file:
            df = pd.read_excel(file)
            df.columns = [col.lower() for col in df.columns]
            websites = []

            for index, row in df.iterrows():
                url = row.get('url', '')
                tag = row.get('tag', '').lower()
                link_to_check = row.get('link_to_check', '')
                anchor_text = row.get('anchor_text', '')

                if url:
                    new_site = Website(
                        url=url,
                        tag=tag,
                        link_to_check=link_to_check,
                        anchor_text=anchor_text,
                        user_id=current_user.id  # Assurez-vous que current_user est importé et utilisé correctement
                    )
                    db.session.add(new_site)
                    websites.append(new_site)

            db.session.commit()  # Commitez les nouveaux sites en base de données

            # Création d'un contexte d'application pour les tâches asynchrones
            app_context = app.app_context()
            app_context.push()

            try:
                # Lancement du traitement asynchrone des sites
                asyncio.run(process_websites(websites))
            finally:
                # Assurez-vous de nettoyer le contexte d'application
                app_context.pop()

            flash("Toutes les URLs ont été ajoutées et traitées", "success")
            return redirect(url_for('index'))
        else:
            flash('Aucun fichier sélectionné', 'error')

    return render_template('import.html')

async def process_websites(websites):
    async with ClientSession() as session:
        tasks = []
        for website in websites:
            task = check_and_update_website_data(session, website)
            tasks.append(task)
        await asyncio.gather(*tasks)

# Fonction pour vérifier les sites et mettre à jour les résultats dans la base de données depuis le fichier excel
async def check_and_update_sites(sites):
    results = await check_websites(sites)
    for url, status in results:
        site = next((site for site in sites if site.url == url), None)
        if site:
            site.status_code = status
            if status == 200:
                link_present, anchor_present = await check_link_and_anchor(site.url, site.link_to_check, site.anchor_text)
                site.link_status = "Lien présent" if link_present else "URL non présente"
                site.anchor_status = "Ancre présente" if anchor_present else "Ancre manquante"
            else:
                site.link_status = "Erreur de vérification"
                site.anchor_status = "Erreur de vérification"
            site.last_checked = datetime.utcnow()
            db.session.commit()

def check_all_sites_weekly():
    with app.app_context():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(check_all_sites())

@app.route('/logout')
def logout():
    logout_user()
    return redirect(url_for('login'))  # Redirige vers la page de connexion après la déconnexion

#configuration de la page Configuration
# Route pour afficher la page de configuration
@app.route('/configuration', methods=['GET', 'POST'])
@login_required
def configuration():
    if request.method == 'POST':
        sms_enabled = request.form.get('sms_enabled') == 'on'
        phone_number = request.form.get('phone_number')
        # Ici, sauvegardez les configurations dans votre base de données
        # Par exemple, supposons qu'il y ait une seule instance de configuration
        config = Configuration.query.first()
        if not config:
            config = Configuration()
            db.session.add(config)
        config.sms_enabled = sms_enabled
        config.phone_number = phone_number
        db.session.commit()
        flash('Configuration sauvegardée avec succès.')
        return redirect(url_for('configuration'))
    else:
        config = Configuration.query.first()
        return render_template('configuration.html', config=config)
    


#Systeme de queue pour l'api babbar.tech
@app.route('/add_url_to_queue', methods=['POST'])
def add_url_to_queue():
    url_to_check = request.form.get('url_to_check')
    if url_to_check:
        url_queue.put(url_to_check)
        print(f"URL ajoutée à la file d'attente: {url_to_check}") 
        return jsonify({"message": "URL ajoutée à la file d'attente"}), 200
    return jsonify({"message": "Aucune URL fournie"}), 400





def process_url_queue():
    while True:
        if not url_queue.empty():
            url_to_check = url_queue.get()
            print(f"Traitement de l'URL: {url_to_check}")
            fetch_url_data(url_to_check)  # Votre fonction existante pour appeler l'API
            url_queue.task_done()  # Marque la tâche comme terminée
            time.sleep(SECONDS_BETWEEN_REQUESTS) # Attendez 60 secondes ou le temps approprié selon votre limite d'API
        else:
            time.sleep(10)  # Si la file d'attente est vide, vérifiez à nouveau après un court délai

#Ajout de page 
@app.route("/robots.txt")
def robots_txt():
    return app.send_static_file("robots.txt")


@app.route('/sitemap.xml')
def sitemap_xml():
    return app.send_static_file('sitemap.xml')

@app.route('/sitemap_index.xml')
def sitemap_index_xml():
    return app.send_static_file('sitemap_index.xml')




def get_anchor_data(user_id):
    total_links = db.session.query(func.count(Website.id)).filter_by(user_id=user_id).scalar()
    anchor_data = db.session.query(
        Website.anchor_text, 
        func.count(Website.id).label('count')
    ).filter_by(user_id=user_id).group_by(Website.anchor_text).all()

    anchor_stats = []
    for anchor, count in anchor_data:
        percentage = (count / total_links) * 100 if total_links > 0 else 0
        anchor_stats.append({'anchor': anchor, 'count': count, 'percentage': percentage})

    return anchor_stats



#Ajout des données pour le dashboard
@app.route('/backlink-analysis')
@login_required
def backlink_analysis():
    user_id = current_user.id  # Obtenez l'ID de l'utilisateur connecté
    # Récupération des données des statuts HTTP
    status_counts_query = db.session.query(
        Website.status_code,
        func.count(Website.status_code)
    ).filter(Website.user_id == user_id).group_by(Website.status_code).all()

    print(status_counts_query)

    status_counts = {"200": 0, "3XX": 0, "4XX": 0, "5XX": 0}
    for status, count in status_counts_query:
        if status == 200:
            status_counts["200"] += count
        elif 300 <= status < 400:
            status_counts["3XX"] += count
        elif 400 <= status < 500:
            status_counts["4XX"] += count
        elif 500 <= status < 600:
            status_counts["5XX"] += count

    # Récupération des données des liens Follow/NoFollow
    follow_counts_query = db.session.query(
        Website.link_follow_status,
        func.count(Website.link_follow_status)
    ).filter(Website.user_id == user_id).group_by(Website.link_follow_status).all()

    print(follow_counts_query)

    follow_counts = {"follow": 0, "nofollow": 0}
    for status, count in follow_counts_query:
        if status.lower() == 'follow':
            follow_counts['follow'] += count
        elif status.lower() == 'nofollow':
            follow_counts['nofollow'] += count
    # Appel à la nouvelle fonction pour obtenir les données des ancres
    anchor_stats = get_anchor_data(user_id)
    # Passer les données au template
    return render_template('backlink_analysis.html', status_counts=status_counts, follow_counts=follow_counts, anchor_stats=anchor_stats)



# Lancez la fonction de traitement en arrière-plan
Thread(target=process_url_queue).start()


if __name__ == '__main__':
    scheduler = BackgroundScheduler()
    # Planifiez 'check_all_sites_weekly' pour s'exécuter chaque semaine
    #scheduler.add_job(check_all_sites_weekly, 'interval', minutes=2)
    scheduler.add_job(check_all_sites_weekly, 'interval', weeks=1)
    scheduler.start()
    app.run(debug=True)