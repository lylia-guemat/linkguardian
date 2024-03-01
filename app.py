from flask import Flask, render_template, request, redirect, url_for, flash
from flask_login import login_user, logout_user, current_user, login_required
from database import db
from flask_migrate import Migrate
import requests
from models import Website
from bs4 import BeautifulSoup
from datetime import datetime,timedelta
from flask_login import LoginManager
from flask import render_template, redirect, url_for, request, flash
from flask_login import login_user, logout_user, current_user
from models import User, db, Configuration
import pandas as pd
import aiohttp
import asyncio
from asyncio import Semaphore
from apscheduler.schedulers.background import BackgroundScheduler
from flask_login import logout_user
from requests.exceptions import RequestException
from urllib.parse import urlparse
from serpapi import GoogleSearch
from flask import jsonify, request
from queue import Queue
import time
from threading import Thread
from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore
import json
from flask import jsonify
from sqlalchemy import func
import pika
from sqlalchemy import case, func
from copy import deepcopy
from sqlalchemy import and_
from sqlalchemy import or_
import threading
from flask_executor import Executor



SECONDS_BETWEEN_REQUESTS = 150

# Constantes pour les limitations de l'API
SEMAPHORE_BABBAR = Semaphore(10)  # Exemple: 10 requêtes simultanées max pour Babbar
MAX_CONCURRENT_REQUESTS = 10
SEMAPHORE_YOURTEXTGURU = Semaphore(2)  # Exemple: 2 requêtes simultanées max pour YourTextGuru
request_counter = 0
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
executor = Executor(app)




# permet de mettre à jour le nom de plateforme d'un site web spécifique en utilisant une requête POST avec les données appropriées.
# La fonction renvoie une réponse JSON pour indiquer le résultat de l'opération.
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
# effectue de manière asynchrone une requête HTTP GET vers une URL donnée, gère les différents scénarios de réussite, 
# d'expiration du délai et d'erreur de client, et retourne un tuple contenant l'URL et un statut ou un message d'erreur approprié.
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
    


# permet de vérifier de manière asynchrone le statut des URLs des sites web spécifiés en utilisant aiohttp avec une gestion du nombre de requêtes simultanées.
# Les résultats sont renvoyés sous la forme d'une liste de tuples contenant l'URL et le statut ou le message d'erreur.    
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
    

# permet d'effectuer de manière asynchrone des requêtes HTTP GET vers une URL avec une gestion des tentatives de réessai en cas d'erreur de type asyncio.TimeoutError ou aiohttp.ClientError. Si la requête réussit,
# l'URL et le statut de la réponse sont renvoyés. Si toutes les tentatives échouent, l'URL et un message d'échec spécifique sont renvoyés.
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



"""*******************************************************************RECHERCHE******************************************************************"""
# cherche un site dans la base de données avec une URL spécifiée, met à jour ses données avec les informations fournies, sauvegarde les changements dans la base de données,
# rafraîchit l'instance du site, et affiche un message indiquant le succès ou l'échec de la mise à jour.                        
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


#  parcourt la liste des résultats (URL, statut) et met à jour le champ status_code dans la base de données pour chaque site correspondant à l'URL fournie. 
# Elle commit ensuite les changements dans la base de données.
def update_website_statuses(results):
    for url, status in results:
        website = Website.query.filter_by(url=url).first()
        if website:
            website.status_code = status
            db.session.commit()
# Créez une file d'attente qui sera utilisée pour stocker les demandes d'API
url_queue = Queue()



#Api babbar.tech
# envoie une requête POST à l'API Babbar pour récupérer des données pour une URL spécifiée. Elle gère les différentes situations de réponse (réussie, échec)
# et les exceptions liées à la requête. Si elle est en mode asynchrone, elle attend une période définie avant de se terminer. 
# La fonction imprime également divers messages dans la console pour suivre le processus.


def fetch_url_data(url_to_check, async_mode=True):
    global request_counter  # Pour modifier la variable globale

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

        # Incrémenter le compteur de requêtes
        request_counter += 1

        # Si le nombre de requêtes atteint 10, introduire un délai
        if not async_mode and request_counter >= MAX_CONCURRENT_REQUESTS:
            time.sleep(SECONDS_BETWEEN_REQUESTS)
            # Réinitialiser le compteur de requêtes
            request_counter = 0

    except requests.exceptions.RequestException as e:
        print(f"Erreur de requête pour {url_to_check} : {e}")



#  effectue plusieurs vérifications sur un site web, notamment la récupération du code de statut HTTP, la vérification de la présence d'un lien et d'une ancre
# dans le contenu HTML, la vérification de l'indexation Google via SERPAPI, et la mise à jour des données dans la base de données. Elle gère également les erreurs 
# potentielles liées à la requête et met à jour les données Babbar de manière synchrone si la fonction n'est pas en mode asynchrone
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


#  prend un ID d'utilisateur, le convertit en entier, puis utilise la session de base de données pour récupérer l'objet utilisateur
# correspondant à partir de la base de données. Cette fonction est utilisée par Flask-Login pour charger un utilisateur lorsqu'il est nécessaire,
# par exemple, lorsqu'un utilisateur est enregistré dans la session et effectue des requêtes ultérieures
@login_manager.user_loader
def load_user(user_id):
    return db.session.get(User, int(user_id))


#gère l'inscription des utilisateurs en vérifiant si l'utilisateur est déjà connecté, en traitant les soumissions de formulaires pour créer de nouveaux utilisateurs, 
# et en affichant le formulaire d'inscription dans le cas d'une requête GET. Elle utilise Flask-Login pour vérifier l'état de connexion de l'utilisateur actuel, 
# SQLAlchemy pour interagir avec la base de données, et des messages flash pour informer l'utilisateur sur le succès ou l'échec de l'inscription.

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


# effectue des appels asynchrones à l'API Babbar, vérifie la présence d'un lien et d'une ancre de manière asynchrone, et commet les changements dans la base de données de manière 
# asynchrone. Elle utilise la gestion des exceptions pour gérer les erreurs potentielles lors des appels asynchrones.
async def check_and_update_website_data(session, website):
    print("test NOONE TESTTTTT")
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
                
                print("j'affiche la réponse status", response.status)
                print("***",website.page_value, website.page_trust, website.bas, website.backlinks_external, website.num_outlinks_ext+"*****************")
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



# gère l'authentification des utilisateurs en vérifiant si un utilisateur est déjà connecté, en traitant les soumissions de formulaires pour vérifier les informations d'identification,
# et en affichant le formulaire de connexion dans le cas d'une requête GET. Elle utilise Flask-Login pour gérer l'état de connexion de l'utilisateur,
# SQLAlchemy pour interagir avec la base de données, et des messages flash pour informer l'utilisateur sur le succès ou l'échec de l'authentification.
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
#En résumé, la fonction permet de vérifier si un lien spécifié est présent dans le contenu HTML d'une page
# et fournit également le statut de suivi de ce lien (suivi ou non-suivi).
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


# la fonction permet de vérifier de manière asynchrone si un lien spécifié est présent dans le contenu HTML d'une page
# et fournit également le statut de suivi de ce lien (suivi ou non-suivi).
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



# cette fonction est responsable de l'ajout d'un site à la base de données, avec des vérifications associées sur l'URL,
# le lien, le texte d'ancre, et le statut de suivi du lien.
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
    valid_sort_fields = ['url', 'status_code', 'tag', 'link_to_check', 'anchor_text', 'source_plateforme']

    # Utilisez la valeur par défaut si le champ de tri n'est pas valide
    if sort_by not in valid_sort_fields:
        sort_by = 'url'

    # Construire la requête de base
    query = db.session.query(Website).filter(Website.user_id == current_user.id)

    # Appliquer les filtres si présents
    if filter_status:
        query = query.filter(Website.status_code == filter_status)
    if filter_tag:
        query = query.filter(Website.tag == filter_tag)

    # Supprimer les doublons d'URL
    query = query.group_by(Website.url, Website.anchor_text)

    # Trier les résultats
    if sort_by == 'url':
        query = query.order_by(Website.url.asc())
    elif sort_by == 'status_code':
        query = query.order_by(Website.status_code.asc())
    # Ajoutez d'autres options de tri si nécessaire

    # Exécuter la requête et récupérer les résultats
    sites = query.all()
    print("popular",sites)
    return render_template('index.html', sites=sites, username=current_user.username)


# fonction automatise le processus de mise à jour des données Babbar pour les sites qui n'ont pas encore ces données. Elle parcourt tous les sites sans données Babbar,
# effectue la mise à jour pour chaque site, et redirige ensuite l'utilisateur vers la page d'accueil.
@app.route('/update_babbar_data')
@login_required
def update_babbar_data():
    # Sélectionnez tous les sites sans données Babbar
    sites_to_update = Website.query.filter_by(page_value=None).all()

    for site in sites_to_update:
        fetch_url_data(site.url, async_mode=False)
        db.session.commit()  # Vous pouvez choisir de commit après chaque mise à jour ou en dehors de la boucle pour toutes les mises à jour en une fois

    return redirect(url_for('index'))


# la fonction check_link_presence détermine la présence d'un lien spécifié dans le contenu HTML d'une page web
def check_link_presence(html_content, link_to_check):
    soup = BeautifulSoup(html_content, 'html.parser')
    return any(link['href'] == link_to_check for link in soup.find_all('a', href=True))


# la fonction check_anchor_presence détermine la présence d'un texte d'ancre spécifié dans le contenu HTML d'une page web.
def check_anchor_presence(html_content, anchor_text):
    soup = BeautifulSoup(html_content, 'html.parser')
    return any(anchor_text in link.text for link in soup.find_all('a'))


# cette fonction permet à l'utilisateur de supprimer un site de la base de données en fonction de son identifiant, 
# puis elle redirige l'utilisateur vers la page d'accueil.
@app.route('/delete_site/<int:site_id>', methods=['POST'])
def delete_site(site_id):
    site_to_delete = Website.query.get(site_id)
    if site_to_delete:
        # Récupérer les doublons en fonction des critères spécifiques
        duplicates = Website.query.filter(and_(
            Website.url == site_to_delete.url,
            Website.anchor_text == site_to_delete.anchor_text,
            Website.id != site_to_delete.id  # Exclure le site à supprimer de la liste des doublons
        )).all()

        # Supprimer les doublons de la base de données
        for duplicate in duplicates:
            db.session.delete(duplicate)
        
        # Supprimer le site sélectionné
        db.session.delete(site_to_delete)
        
        db.session.commit()
    return redirect(url_for('index'))



@app.route('/delete_all_sites', methods=['POST'])
def delete_all_sites():
    # Supprimer tous les sites de la base de données
    Website.query.delete()
    db.session.commit()
    return redirect(url_for('index'))


# cette fonction est utilisée dans les templates Flask comme filtre pour attribuer une couleur spécifique à un tag donné.
# Si le tag n'est pas dans la liste prédéfinie, la fonction renvoie une couleur par défaut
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

    

# cette fonction asynchrone permet de vérifier la présence d'un lien et d'un texte d'ancre spécifiés dans le contenu HTML d'une page, 
# ainsi que de récupérer le statut de suivi du lien.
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




# cette fonction asynchrone est utilisée pour récupérer des données sur une URL depuis l'API de Babbar Tech de manière asynchrone,
# mettre à jour les informations du site dans la base de données, et committer les changements
async def fetch_url_data_async(urls_to_check):
    payload_list = [{"url": url} for url in urls_to_check]
    headers = {
        "Content-Type": "application/json",
        "Authorization": "Bearer lrU6gM7ev17v45DTS45dqznlEVvoapsNIotq5aQMeusGOtemdrWlqcpkIIMv"
    }

    batch_size = 5  # Nombre d'URLs à traiter à la fois
    for i in range(0, len(payload_list), batch_size):
        batch_payload = payload_list[i:i+batch_size]
        async with aiohttp.ClientSession() as session:
            for payload in batch_payload:
                async with session.post('https://www.babbar.tech/api/url/overview/main', json=payload, headers=headers) as response:
                    if response.status == 200:
                        data = await response.json()
                        update_website_data(payload["url"], data)
                        db.session.commit()
                    else:
                        print(f"Échec de la récupération des données pour {payload['url']} : {response.status}")

            # Attendre avant de traiter le prochain lot
            await asyncio.sleep(150)  # Attendre 1 minute entre les lots




####################################################################################SERP API Async##############################################################################################################

# cette fonction est utilisée pour vérifier si une URL donnée est indexée sur Google en utilisant l'API SERPAPI.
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
        
@app.route('/get_latest_sites_data')
def get_latest_sites_data():
    # Récupérer les données les plus récentes depuis la base de données
    sites = Website.query.group_by(Website.url).order_by(func.max(Website.last_checked).desc()).all()
    # Convertir les données en un format JSON
    sites_data = [{
        "url": site.url,
        "link_to_check": site.link_to_check,
        "status_code": site.status_code,
        "link_status": site.link_status,
        "anchor_status" : site.anchor_status,
        "last_checked": site.last_checked,
        "page_value" : site.page_value,
        "page_trust" : site.page_trust,
        "bas" : site.bas,
        "backlinks_external": site.backlinks_external,
        "num_outlinks_ext" : site.num_outlinks_ext,
        "link_follow_status": site.link_follow_status,
        "google_index_status" : site.google_index_status,
    } for site in sites]
    print("$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ ELLE MARCHE $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$")
    return jsonify({'sites': sites_data})

##################################################################################################################################################################################################
# conçue pour être déclenchée via une requête POST sur la route /check_all_sites. Elle envoie des messages à une file d'attente RabbitMQ,
# chaque message contenant les détails d'un site, afin d'initier la vérification de tous les sites enregistrés dans la base de données.
# Route pour vérifier tous les sites


    



"""########################################################################IIICIII############################################################################################"""
# route pour l'upload de fichier excel contenant les sites à vérifier
# cette fonction permet d'importer des données à partir d'un fichier Excel, crée de nouveaux objets Website dans la base de données,
# et lance un traitement asynchrone pour ces sites nouvellement importés. La fonction prend en charge la gestion de fichiers, 
# la lecture de données Excel, la création d'objets SQLAlchemy, et l'exécution de tâches asynchrones.
@app.route('/check_all_sites', methods=['POST'])
def check_all_sites():
    print("Début de la préparation des messages pour la vérification des sites")
    if request.method == 'POST':
        try:
            # Connexion à RabbitMQ avec des paramètres de connexion ajustés
            parameters = pika.ConnectionParameters('localhost', connection_attempts=5, retry_delay=10)  
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            channel.queue_declare(queue='site_check_queue')
            
            # Récupérer tous les sites
            sites = Website.query.group_by(Website.url).order_by(func.max(Website.last_checked).desc()).all()
            for site in sites:
                # Préparer le message avec les détails du site
                message = json.dumps({
                    "url": site.url,
                    "link_to_check": site.link_to_check,
                    "anchor_text": site.anchor_text,
                })
                channel.basic_publish(exchange='',
                                    routing_key='site_check_queue',
                                    body=message)
            
            # Lancement du traitement asynchrone des sites
            asyncio.run(process_websites(sites))
            
            flash("Toutes les URLs ont été ajoutées et traitées", "success")
            connection.close()  # Fermeture de la connexion une fois que les messages ont été envoyés
            
            return redirect(url_for('index'))
        except pika.exceptions.AMQPConnectionError as e:
            # Gérer les erreurs de connexion à RabbitMQ
            flash('Erreur de connexion à RabbitMQ', 'error')
            return redirect(url_for('index'))
    else:
        flash('Aucun fichier sélectionné', 'error')

    return redirect(url_for('index'))

     
@app.route('/import', methods=['GET', 'POST'])
def import_data():
    if request.method == 'POST':
        file = request.files['file']
        if file:
            df = pd.read_excel(file)
            df.columns = [col.lower() for col in df.columns]
            print("Affichage des colonnes", df.columns)
            websites = []

            for index, row in df.iterrows():
                url = row.get('url', '')
                tag = row.get('tag', '').lower()
                source_plateforme = row.get('plateforme', '')
                link_to_check = row.get('link_to_check', '')
                anchor_text = row.get('anchor_text', '')

                if url:
                    new_site = Website(
                        url=url,
                        tag=tag,
                        source_plateforme=source_plateforme,
                        link_to_check=link_to_check,
                        anchor_text=anchor_text,
                        user_id=current_user.id
                    )

                    db.session.add(new_site)
                    websites.append(new_site)

            db.session.commit()  # Commit des nouveaux sites en base de données

            # Lancement du traitement asynchrone des sites
            asyncio.run(process_websites(websites))
            get_latest_sites_data()
            print("£££££££££££££££££££££££££££££££££££££££££££££££££££££££££££££££££££")
            flash("Toutes les URLs ont été ajoutées et traitées", "success")
           
            return redirect(url_for('index'))
        else:
            flash('Aucun fichier sélectionné', 'error')

    return render_template('import.html')



# traiter en parallèle plusieurs sites web de manière asynchrone. Pour chaque site, elle appelle une fonction asynchrone
# check_and_update_website_data qui effectue une vérification et une mise à jour des données

async def process_websites(websites):

    async with ClientSession() as session:

        tasks = [check_status(website.id) for website in websites]

        await asyncio.gather(*tasks)



"""********************************************************************CHECK_STATUS**********************************************************************************"""


# Une fonction est conçue pour déclencher la vérification du statut du lien et du texte d'ancre, ainsi que la mise à jour des données Babbar pour un site spécifié.
# Après avoir effectué ces opérations, elle sauvegarde les changements dans la base de données et redirige l'utilisateur vers la page d'accueil.
@app.route('/check_status/<int:site_id>', methods=['GET', 'POST'])
async def check_status(site_id):
    site = Website.query.get(site_id)
    if site:
        try:
            # Créez une copie de l'instance site
            site_copy = deepcopy(site)

            # Perform check status
            perform_check_status(site.id)  # Vérifiez le statut du lien et l'ancre

            # Fetch URL data
            fetch_url_data(site.url, async_mode=False)  # Mettez à jour les données Babbar

            # Mettez à jour les données de l'instance site
            site.last_checked = datetime.utcnow()  # Nouvelle date de vérification
            db.session.commit()  # Sauvegardez les changements dans la base de données

            # Créez une nouvelle entrée avec les données de la copie
            new_site = Website(
                url=site_copy.url,
                status_code=site_copy.status_code,
                tag=site_copy.tag,
                source_plateforme=site_copy.source_plateforme,
                link_to_check=site_copy.link_to_check,
                anchor_text=site_copy.anchor_text,
                link_status=site_copy.link_status,
                anchor_status=site_copy.anchor_status,
                last_checked=site_copy.last_checked,
                user_id=site_copy.user_id,
                page_value=site_copy.page_value,
                page_trust=site_copy.page_trust,
                bas=site_copy.bas,
                backlinks_external=site_copy.backlinks_external,
                num_outlinks_ext=site_copy.num_outlinks_ext,
                link_follow_status=site_copy.link_follow_status,
                google_index_status=site_copy.google_index_status
            )

            db.session.add(new_site)
            db.session.commit()  # Sauvegardez tous les changements dans la base de données

        except RequestException as e:
            # Gérer les erreurs de requête
            print(f"Erreur de requête : {e}")

    return redirect(url_for('index'))



# Fonction pour vérifier les sites et mettre à jour les résultats dans la base de données depuis le fichier excel
# vérifier les sites web de manière asynchrone, obtenir leurs statuts et mettre à jour les informations dans la base de données en fonction des résultats de la vérification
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



#utilisée pour planifier une vérification hebdomadaire de tous les sites web en appelant la fonction asynchrone check_all_sites() dans un contexte approprié.
def check_all_sites_weekly():
    with app.app_context():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(check_all_sites())


#configuration de la page Configuration
# Route pour afficher la page de configuration
# afficher et mettre à jour les configurations de l'application. Si la méthode est GET, elle affiche simplement la page de configuration avec les valeurs actuelles. 
# Si la méthode est POST, elle traite les données du formulaire, met à jour la configuration dans la base de données, et redirige l'utilisateur vers la page de configuration
# avec un message de confirmation.        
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

# permet d'ajouter des URL à une file d'attente en réponse à des requêtes POST. Elle offre un mécanisme simple pour planifier des tâches en ajoutant
# des URLs à une file d'attente depuis l'extérieur de l'application Flask.
@app.route('/add_url_to_queue', methods=['POST'])
def add_url_to_queue():
    url_to_check = request.form.get('url_to_check')
    if url_to_check:
        url_queue.put(url_to_check)
        print(f"URL ajoutée à la file d'attente: {url_to_check}") 
        return jsonify({"message": "URL ajoutée à la file d'attente"}), 200
    return jsonify({"message": "Aucune URL fournie"}), 400



#  traiter de manière continue les URL présentes dans une file d'attente. Elle s'assure que le traitement est effectué à un rythme régulier,
# avec une pause entre chaque traitement pour respecter une éventuelle limite d'API. conçue pour être exécutée dans un thread ou un processus séparé,
# de manière à ne pas bloquer le fonctionnement principal de l'application.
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
# permet à un utilisateur ou à un robot d'accéder au fichier "robots.txt" en visitant l'URL "/robots.txt" de l'application Flask. Le fichier "robots.txt" est généralement utilisé
# pour fournir des directives aux robots d'exploration web sur la manière dont ils devraient accéder et explorer le site.
@app.route("/robots.txt")
def robots_txt():
    return app.send_static_file("robots.txt")


#  permet à un utilisateur ou à un robot d'accéder au fichier "sitemap.xml" en visitant l'URL '/sitemap.xml' de l'application Flask. Le fichier "sitemap.xml" est généralement utilisé
# pour fournir des informations structurées sur la structure du site aux moteurs de recherche.
@app.route('/sitemap.xml')
def sitemap_xml():
    return app.send_static_file('sitemap.xml')

#  permet à un utilisateur ou à un robot d'accéder au fichier "sitemap_index.xml" en visitant l'URL '/sitemap_index.xml' de l'application Flask. Le fichier "sitemap_index.xml" est 
# généralement utilisé pour référencer plusieurs fichiers de sitemap et indiquer aux moteurs de recherche où trouver des informations détaillées sur la structure du site.
@app.route('/sitemap_index.xml')
def sitemap_index_xml():
    return app.send_static_file('sitemap_index.xml')



#Ajout des données pour le dashboard
# ette route récupère et affiche des informations statistiques sur les backlinks pour un utilisateur spécifique, y compris le nombre de liens par statut HTTP,
# le nombre de liens Follow et NoFollow, ainsi que les statistiques d'ancrage. Ces informations sont ensuite rendues dans un template HTML pour affichage sur la page.
@app.route('/backlink-analysis')
@login_required
def backlink_analysis():
    user_id = current_user.id  # Obtenez l'ID de l'utilisateur connecté
    # Récupération des données des statuts HTTP
    subquery = db.session.query(
    Website.url,
    func.max(Website.last_checked).label('max_last_checked')
    ).filter(
    Website.user_id == user_id
    ).group_by(Website.url).subquery()

# ******************************Requête principale pour récupérer les données de statut HTTP pour les URL avec la date last_checked la plus récente***************************
    status_counts_query = db.session.query(
    Website.status_code,
    func.count(Website.status_code)
    ).join(
    subquery,
    and_(
        Website.url == subquery.c.url,
        Website.last_checked == subquery.c.max_last_checked
    )
    ).filter(Website.user_id == user_id).group_by(Website.status_code).all()

    print(status_counts_query)

    status_counts = {"200": 0, "3XX": 0, "4XX": 0, "5XX": 0, "404": 0}
    for status, count in status_counts_query:
        if status == 200:
            status_counts["200"] += count
        elif 300 <= status < 400:
            status_counts["3XX"] += count
        elif 400 <= status < 500:
            status_counts["4XX"] += count
        elif 500 <= status < 600:
            status_counts["5XX"] += count
        elif status == 404:
            status_counts["404"] += count    

    # Récupération des données des liens Follow/NoFollow
    subquery = db.session.query(
    Website.url,
    func.max(Website.last_checked).label('max_last_checked')
    ).filter(
    Website.user_id == user_id
    ).group_by(Website.url).subquery()

    # Requête principale pour récupérer les données de statut de suivi de lien pour les URL avec la date last_checked la plus récente
    follow_counts_query = db.session.query(
    Website.link_follow_status,
    func.count(Website.link_follow_status)
    ).join(
    subquery,
    and_(
        Website.url == subquery.c.url,
        Website.last_checked == subquery.c.max_last_checked
    )
    ).filter(
    Website.user_id == user_id,
    or_(
        Website.link_follow_status != None,  # Exclure les lignes avec link_follow_status NULL
        Website.link_follow_status != ''     # Exclure les lignes avec link_follow_status vide (si nécessaire)
    )
).group_by(Website.link_follow_status).all()

    follow_counts = {"follow": 0, "nofollow": 0}
    for status, count in follow_counts_query:
        if status.lower() == 'follow':
            follow_counts['follow'] += count
        elif status.lower() == 'nofollow':
            follow_counts['nofollow'] += count
            
    # Appel à la nouvelle fonction pour obtenir les données des ancres        
    # Fetch data for source URL counts
    subquery = db.session.query(
    Website.url,
    func.max(Website.last_checked).label('max_last_checked')
     ).filter(
    Website.user_id == user_id
     ).group_by(Website.url).subquery()

    #************************** Requête principale pour récupérer les données de statut des URL source pour les URL avec la date last_checked la plus récente*************************
    source_url_counts_query = db.session.query(
    Website.link_status,
    func.count(Website.link_status)
    ).join(
    subquery,
    and_(
        Website.url == subquery.c.url,
        Website.last_checked == subquery.c.max_last_checked
    )
   ).filter(Website.user_id == user_id, 
            or_(
       Website.user_id == user_id,
       Website.link_status != 'Erreur de vérification'
    )
            ).group_by(Website.link_status).all()

    source_url_counts = {"Lien présent": 0, "Lien absent": 0}
    for status, count in source_url_counts_query:
        if status.lower() == 'lien présent':
            source_url_counts['Lien présent'] += count
        elif status.lower() == 'lien absent':
            source_url_counts['Lien absent'] += count

    
      # ****************************************************Récupération des données des tags***************************************************************
    tag_stats_query = db.session.query(
        Website.tag,
        func.count(Website.tag)
    ).join(
        subquery,
        and_(
            Website.url == subquery.c.url,
            Website.last_checked == subquery.c.max_last_checked
        )
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.tag).all()

    total_count = sum(count for _, count in tag_stats_query)
    tag_stats = [{"tag": tag, "count": count, "percentage": (count / total_count) * 100} for tag, count in tag_stats_query]

    # **************************************************Récupération des données backlinks des sites********************************************************
    site_stats_query = db.session.query(
    Website.tag,
    func.count(Website.tag)
    ).join(
    subquery,
    and_(
        Website.url == subquery.c.url,
        Website.last_checked == subquery.c.max_last_checked
    )
    ).filter(
    Website.user_id == user_id
    ).group_by(Website.tag).all()
    total_count_sites = sum(count for site, count in site_stats_query)
    site_stats = [{"site": site, "count": count, "percentage": (count / total_count_sites) * 100} for site, count in site_stats_query] 

    
    outlinks_stats = get_outlinks_data(user_id)
    google_index_data = get_google_index_data(user_id)
    google_index_data_tag = get_google_index_data_tag(user_id)
    page_value_data = get_page_value_data(user_id)
    page_trust_data = get_page_trust_data(user_id)
    anchor_data = get_anchor_data(user_id)
    anchor_stats = get_anchor_data(user_id)
    tag_stats1 = get_tag_data(user_id)
    tag_data = get_tag_data(user_id)

    # Passer les données au template
    return render_template('backlink_analysis.html', status_counts=status_counts, follow_counts=follow_counts, anchor_stats=anchor_stats, tag_stats1=tag_stats1,
    source_url_counts=source_url_counts,outlinks_stats=outlinks_stats, google_index_data=google_index_data, page_value_data=page_value_data, tag_data=tag_data,
      page_trust_data=page_trust_data, anchor_data=anchor_data, tag_stats=tag_stats, site_stats=site_stats,google_index_data_tag=google_index_data_tag )


#  fournit une analyse statistique des textes d'ancrage utilisés par un utilisateur, en calculant le nombre de liens et le pourcentage associé pour chaque texte d'ancre.
# Ces statistiques peuvent être utiles pour comprendre la diversité des ancres de liens dans le contenu associé à un utilisateur spécifique.

def get_anchor_data(user_id):
    # Sous-requête pour obtenir la date last_checked la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked'),
        Website.user_id
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()

    # Requête pour compter le nombre total de liens avec la date last_checked la plus récente entre les doublons
    total_links = db.session.query(func.count()).select_from(subquery).scalar()

    # Requête principale pour récupérer les données d'ancres pour les URL avec la date last_checked la plus récente
    anchor_data = db.session.query(
        Website.anchor_text, 
        func.count(Website.id).label('count')
    ).join(
        subquery,
        and_(
            Website.url == subquery.c.url, 
            Website.last_checked == subquery.c.max_last_checked
        )
    ).filter_by(user_id=user_id).group_by(Website.anchor_text).all()

    # Calcul des statistiques des ancres
    anchor_stats = []
    for anchor, count in anchor_data:
        percentage = (count / total_links) * 100 if total_links > 0 else 0
        anchor_stats.append({'anchor': anchor, 'count': count, 'percentage': percentage})

    return anchor_stats


def get_tag_data(user_id):
    # Sous-requête pour obtenir la date last_checked la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked'),
        Website.user_id
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()

    # Requête pour compter le nombre total de liens avec la date last_checked la plus récente entre les doublons
    total_links = db.session.query(func.count()).select_from(subquery).scalar()

    # Requête principale pour récupérer les données de tags pour les URL avec la date last_checked la plus récente
    tag_data = db.session.query(
        Website.tag, 
        func.count(Website.id).label('count')
    ).join(
        subquery,
        and_(
            Website.url == subquery.c.url, 
            Website.last_checked == subquery.c.max_last_checked
        )
    ).filter_by(user_id=user_id).group_by(Website.tag).all()

    # Calcul des statistiques des tags
    tag_stats = []
    for tag, count in tag_data:
        percentage = (count / total_links) * 100 if total_links > 0 else 0
        tag_stats.append({'tag': tag, 'count': count, 'percentage': percentage})

    return tag_stats

def get_outlinks_data(user_id):
    # Sous-requête pour obtenir la date last_checked la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()

    # Requête principale pour récupérer les données d'outlinks pour les URL avec la date last_checked la plus récente
    outlinks_data = db.session.query(
        Website.anchor_text, 
        func.count(Website.id).label('count')
    ).join(
        subquery,
        and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
    ).filter(
        Website.user_id == user_id,
        Website.num_outlinks_ext.isnot(None)  # Assurez-vous que num_outlinks_ext n'est pas nul
    ).group_by(Website.anchor_text).all()

    # Calcul des statistiques des liens sortants
    total_links = db.session.query(func.count(Website.id)).filter_by(user_id=user_id).scalar()
    outlinks_stats = []
    for anchor, count in outlinks_data:
        percentage = (count / total_links) * 100 if total_links > 0 else 0
        outlinks_stats.append({'anchor': anchor, 'count': count, 'percentage': percentage})

    return outlinks_stats

@app.route('/get_urls')
def get_urls():
    user_id = current_user.id  # Obtenez l'ID de l'utilisateur connecté
    anchor_text = request.args.get('anchor_text')  # Obtenez l'ancre sélectionnée depuis la requête

    # Sous-requête pour obtenir la date la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id,
        Website.anchor_text == anchor_text
    ).group_by(Website.url).subquery()

    # Requête principale pour récupérer les URLs avec la date last_checked la plus récente
    urls_query = db.session.query(Website.url).join(
        subquery,
        and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
    ).all()

    # Formattez les résultats en une liste d'URLs
    urls = [url[0] for url in urls_query]
    print("les urls sont là", urls)
    return jsonify(urls)


@app.route('/get_tag_urls')
def get_tag_urls():
    user_id = current_user.id
    tag = request.args.get('tag')  # Modifier pour récupérer le tag sélectionné

    # Sous-requête pour obtenir la date la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id,
        Website.tag == tag  # Modifier pour utiliser le champ tag
    ).group_by(Website.url).subquery()

    # Requête principale pour récupérer les URLs avec la date last_checked la plus récente
    urls_query = db.session.query(Website.url).join(
        subquery,
        and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
    ).all()

    # Formattez les résultats en une liste d'URLs
    urls = [url[0] for url in urls_query]
    return jsonify(urls)

def get_page_value_data(user_id):
    # Sub-requête pour obtenir la date last_checked la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()

    # Requête principale pour récupérer les données de page_value pour les URL avec la date last_checked la plus récente
    page_value_data = db.session.query(
        Website.anchor_text,
        Website.url,
        Website.page_value
    ).join(
        subquery,
        and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
    ).filter(
        Website.user_id == user_id
    ).all()
    
    # Formattez les résultats
    return [{'anchor_text': data.anchor_text, 'url': data.url, 'page_value': data.page_value} for data in page_value_data]


def get_page_trust_data(user_id):
# Sub-requête pour obtenir la date last_checked la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()


    page_trust_data = db.session.query(
        Website.anchor_text,
        Website.url,
        Website.page_trust
    ).join(
        subquery,
        and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
    ).filter(Website.user_id == user_id
    ).all()
    return [{'anchor_text': data.anchor_text, 'url': data.url, 'page_trust': data.page_trust} for data in page_trust_data]


def get_google_index_data(user_id):
    # Sous-requête pour obtenir la date last_checked la plus récente pour chaque URL
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()

    # Requête principale pour récupérer les données d'indexation Google pour les URL avec la date last_checked la plus récente
    google_index_data = db.session.query(
        Website.anchor_text,
        func.sum(case((Website.google_index_status == 'Indexé !', 1), else_=0)).label('count_indexed'),
        func.sum(case((Website.google_index_status == 'Non indexé', 1), else_=0)).label('count_not_indexed')
    ).join(
        subquery,
        and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.anchor_text).all()

    return google_index_data


def get_google_index_data_tag(user_id):
    # Requête principale pour récupérer les données d'indexation Google pour les URL avec la date last_checked la plus récente
    subquery = db.session.query(
        Website.url,
        func.max(Website.last_checked).label('max_last_checked')
    ).filter(
        Website.user_id == user_id
    ).group_by(Website.url).subquery()

    google_index_data_tag = db.session.query(
        Website.tag,  # Sélectionnez le champ tag au lieu de anchor_text
        func.sum(case((Website.google_index_status == 'Indexé !', 1), else_=0)).label('count_indexed'),
        func.sum(case((Website.google_index_status == 'Non indexé', 1), else_=0)).label('count_not_indexed')
        ).join(
          subquery,
          and_(Website.url == subquery.c.url, Website.last_checked == subquery.c.max_last_checked)
        ).filter(
            Website.user_id == user_id
        ).group_by(Website.tag).all()

    return google_index_data_tag



@app.route('/get_values')
def get_values():
    user_id = current_user.id
    anchor_text = request.args.get('anchor_text')
    selected_url = request.args.get('url')

    # Récupérez toutes les lignes correspondant à l'URL et à l'ancre spécifiées
    values_query = db.session.query(
        Website.page_value,
        Website.page_trust,
        Website.bas,
        Website.backlinks_external,
        Website.num_outlinks_ext,
        Website.last_checked  # Ajoutez la colonne last_checked à la requête
    ).filter(
        Website.user_id == user_id,
        Website.anchor_text == anchor_text,
        Website.url == selected_url
    ).all()

    if values_query:
        # Créez des listes pour stocker les valeurs de chaque colonne
        page_values = []
        page_trusts = []
        bas_values = []
        backlinks = []
        outlinks = []
        last_checked_dates = []

        # Parcourez les résultats et extrayez les valeurs de chaque colonne
        for row in values_query:
            # Vérifiez si les valeurs ne sont pas nulles avant de les ajouter aux listes
           if row.page_value is not None:
              page_values.append(row.page_value)
           if row.page_trust is not None:
              page_trusts.append(row.page_trust)
           if row.bas is not None:
              bas_values.append(row.bas)
           if row.backlinks_external is not None:
              backlinks.append(row.backlinks_external)
           if row.num_outlinks_ext is not None:
              outlinks.append(row.num_outlinks_ext)

            # Vérifiez si row.last_checked est différent de None avant de le formater
           if row.last_checked is not None:
              last_checked_dates.append(row.last_checked.strftime('%Y-%m-%d %H:%M:%S'))
           else:
              last_checked_dates.append(None)  # ou une autre valeur par défaut si nécessaire
               
        # Formattez les résultats en un objet JSON
        values = {
            'page_value': page_values,
            'page_trust': page_trusts,
            'bas': bas_values,
            'backlinks': backlinks,
            'outlinks': outlinks,
            'last_checked': last_checked_dates  # Ajoutez les dates à l'objet JSON
        }

        print("j'affiche les valeurs", values)
        return jsonify(values)
    else:
        # Retournez une réponse vide si aucune valeur n'est trouvée
        return jsonify({})

@app.route('/get_values_tags')
def get_values_tags():
    user_id = current_user.id
    tags = request.args.get('tags')
    selected_url = request.args.get('url')

    # Récupérez toutes les lignes correspondant à l'URL et à l'ancre spécifiées
    values_query = db.session.query(
        Website.page_value,
        Website.page_trust,
        Website.bas,
        Website.backlinks_external,
        Website.num_outlinks_ext,
        Website.last_checked  # Ajoutez la colonne last_checked à la requête
    ).filter(
        Website.user_id == user_id,
        Website.tag == tags,
        Website.url == selected_url
    ).all()

    if values_query:
        # Créez des listes pour stocker les valeurs de chaque colonne
        page_values = []
        page_trusts = []
        bas_values = []
        backlinks = []
        outlinks = []
        last_checked_dates = []

        # Parcourez les résultats et extrayez les valeurs de chaque colonne
        for row in values_query:
            # Vérifiez si les valeurs ne sont pas nulles avant de les ajouter aux listes
           if row.page_value is not None:
              page_values.append(row.page_value)
           if row.page_trust is not None:
              page_trusts.append(row.page_trust)
           if row.bas is not None:
              bas_values.append(row.bas)
           if row.backlinks_external is not None:
              backlinks.append(row.backlinks_external)
           if row.num_outlinks_ext is not None:
              outlinks.append(row.num_outlinks_ext)

            # Vérifiez si row.last_checked est différent de None avant de le formater
           if row.last_checked is not None:
              last_checked_dates.append(row.last_checked.strftime('%Y-%m-%d %H:%M:%S'))
           else:
              last_checked_dates.append(None)  # ou une autre valeur par défaut si nécessaire
               
        # Formattez les résultats en un objet JSON
        values = {
            'page_value': page_values,
            'page_trust': page_trusts,
            'bas': bas_values,
            'backlinks': backlinks,
            'outlinks': outlinks,
            'last_checked': last_checked_dates  # Ajoutez les dates à l'objet JSON
        }

        print("j'affiche les valeurs", values)
        return jsonify(values)
    else:
        # Retournez une réponse vide si aucune valeur n'est trouvée
        return jsonify({})
    

# cette fonction est utilisée pour déconnecter l'utilisateur et le rediriger vers la page de connexion de l'application Flask.
@app.route('/logout')
def logout():
    logout_user()
    return redirect(url_for('login'))  # Redirige vers la page de connexion après la déconnexion


# Lancez la fonction de traitement en arrière-plan
Thread(target=process_url_queue).start()


def start_scheduler():
    scheduler = BackgroundScheduler()
    scheduler.add_job(check_all_sites_weekly, 'interval', weeks=1)
    scheduler.start()

# l'exécution de la fonction check_all_sites_weekly à des intervalles réguliers (une fois par semaine) en utilisant le planificateur Flask APScheduler.
#  Ensuite, il démarre l'application Flask en mode débogage.
if __name__ == '__main__':

        Thread(target=start_scheduler).start()
        app.run(debug=True)

        """with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
      scheduler = BackgroundScheduler()
      scheduler.add_job(check_all_sites_weekly, 'interval', weeks=1)
      scheduler.start()
      app.run(debug=True)"""