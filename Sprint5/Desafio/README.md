# Desafio

Nesta *sprint* foi inciada as duas primeiras etapas do desafio final, que consinste na construção de um ***Data Lake*** a partir de dados de *APIs*, nestas primeiras etapas foram feitas as ingestões, a primeira utilizando a biblioteca **boto3** para enviar arquivos .csv para um ***Bucket S3***, e a segunda utilizando **Amazon Lambda** para fazer requisições para *APIs* com intuito de complementar os dados.

Para esta etapa, foi solicitado a definição das análises que serão feitas ao fim do desafio em cima destes dados, portanto minha questão será:

# Questões
Para as questões foi definida uma questão geral, e algumas análises para tentar responder esta questão:

## Quais fatores mais influenciam a avaliação média de um filme?

Para tentar responder esta pergunta, foram definidas as seguintes análises:

1. Verificar a correlação de Pearson:

    Avaliar a relação entre a nota média e variáveis quantitativas como duração (runtime), número de votos (vote_count), popularidade (popularity), orçamento (budget) e receita (revenue).

2. Modelar uma regressão multivariada:

    Utilizar uma regressão linear múltipla ou modelo de árvore de decisão para entender quais variáveis mais impactam a avaliação média, medindo a importância de cada uma.

3. Comparar a avaliação média por popularidade:

    Investigar se filmes mais populares (segundo a métrica popularity da TMDB) também são mais bem avaliados ou se há divergência entre popularidade e qualidade percebida.

4. Avaliar o impacto de orçamento e receita:

    Explorar se filmes com maiores orçamentos e/ou maior retorno financeiro (revenue / budget) tendem a obter melhores avaliações.

5. Explorar a variação das notas ao longo do tempo:

    Analisar como a avaliação média se comporta por década ou ano de lançamento, verificando se há tendências temporais.

# Etapas

1. Primeiramente foi necessário baixar os arquivos .csv para fazer a primeira ingestão, após, foi desenvolvido o seguinte código utilizando a biblioteca **boto3** para enviar os arquivos para o ***Bucket S3***:

        from dotenv import load_dotenv  

        load_dotenv()

        import boto3
        from datetime import datetime
        import os

        BUCKET_NAME = "data-lake-do-murilo"
        RAW_PREFIX = "Raw/Local/CSV"
        TODAY = datetime.now().strftime("%Y/%m/%d")

        def upload_csv_to_s3(file_name, data_type):
            s3 = boto3.client('s3')
            s3_key = f"{RAW_PREFIX}/{data_type}/{TODAY}/{file_name}"
            
            try:
                s3.upload_file(
                    f"/data/{file_name}",
                    BUCKET_NAME,
                    s3_key
                )
                print(f"Arquivo {file_name} enviado para S3://{BUCKET_NAME}/{s3_key}")
            except Exception as e:
                print(f"Erro ao enviar {file_name}: {str(e)}")

        if __name__ == "__main__":
            upload_csv_to_s3("movies.csv", "Movies")
            upload_csv_to_s3("series.csv", "Series")
            
Este código utiliza variáveis de ambiente para utilizar com segurança as chaves de acesso da **AWS**, além de utilizar sempre a data atual.

2. Posteriormente foi desenvlvido o seguinte arquivo *Dockerfile* para criar a imagem com o script e utilizá-lo em um container:

    FROM python:3.9-slim

    WORKDIR /app

    COPY requirements.txt .
    RUN pip install --no-cache-dir -r requirements.txt

    COPY src/ /app/

    VOLUME /data

    CMD ["python", "/app/upload_to_s3.py"]

3. Após criar o container, foi necessário criar o *bucket* para armazenar os arquivos.

![S3 Bucket criado](../Evidencias/createBucket.webp)

4. Com o *bucket* criado, podemos executar o *container* e verificar os dados no S3:

![Execução script etapa 1](../Evidencias/scriptEtapa1.webp)

![Arquivos CSV no Bucket](../Evidencias/CSVnoS3.webp)

5. Após finalizar a primeira etapa foi possível analisar as colunas do arquivo e definir as análises que vão ser executadas no fim do desafio, descritas no início do documento.

6. Com as análises definidas foi possível desenvolver o seguinte código para fazer requisições para a **API TMDB**:

Primeiro, são importadas todas as bibliotecas necessárias para lidar com requisições HTTP, comunicação com o S3, manipulação de JSON, controle de tempo e acesso à API TMDb.

    import boto3
    import json
    import os
    import time
    from datetime import datetime
    from tmdbv3api import TMDb, Movie, Genre
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

Em seguida, a API do TMDb é configurada utilizando uma chave armazenada em uma variável de ambiente chamada TMDB_API_KEY. Também é definido que as respostas da API devem vir em português (pt-BR).

    tmdb = TMDb()
    tmdb.api_key = os.getenv("TMDB_API_KEY")
    tmdb.language = 'pt-BR'
    movie = Movie()
    genre = Genre()

Aqui é feito um mapeamento entre os nomes dos gêneros e seus respectivos IDs. Depois, são extraídos os IDs específicos para os gêneros "war" (guerra) e "crime", que serão utilizados para filtrar os filmes posteriormente.

    GENRE_MAP = {g["name"].lower(): g["id"] for g in genre.movie_list()}
    WAR_ID = GENRE_MAP.get("war")
    CRIME_ID = GENRE_MAP.get("crime")

Este trecho cria uma sessão HTTP configurada com uma estratégia de "retry" (tentativa de repetição), que irá reexecutar requisições automaticamente em caso de erros como 429 (muitas requisições) ou falhas de servidor (500, 502, etc.).

    session = requests.Session()
    retry_strategy = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504]
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)

Como a API da TMDb possui limites de requisição por segundo, este trecho implementa um controle simples de "rate limit", garantindo um intervalo mínimo entre chamadas.

    REQUEST_DELAY = 0.3
    LAST_REQUEST_TIME = 0

    def rate_limited_request():
        global LAST_REQUEST_TIME
        elapsed = time.time() - LAST_REQUEST_TIME
        if elapsed < REQUEST_DELAY:
            time.sleep(REQUEST_DELAY - elapsed)
        LAST_REQUEST_TIME = time.time()

Esta função verifica se o filme possui o gênero "guerra" ou "crime", comparando os IDs dos gêneros presentes no filme.

    def is_war_or_crime(movie_detail):
        genre_ids = [g.id for g in movie_detail.genres]
        return WAR_ID in genre_ids or CRIME_ID in genre_ids

A função abaixo busca os detalhes de um filme específico usando seu movie_id. Se o filme tiver pelo menos 10.000 votos e for do gênero desejado, ele retorna um dicionário com os dados selecionados; caso contrário, retorna None.

    def process_movie(movie_id):
        try:
            rate_limited_request()
            details = movie.details(movie_id)
            
            if details.vote_count >= 10000 and is_war_or_crime(details):
                return {
                    "id": details.id,
                    "title": details.title,
                    "runtime": details.runtime,
                    "vote_average": details.vote_average,
                    "vote_count": details.vote_count,
                    "popularity": details.popularity,
                    "budget": details.budget,
                    "revenue": details.revenue,
                    "release_date": details.release_date,
                    "genres": [g.name for g in details.genres]
                }
        except Exception as e:
            print(f"Erro ao processar filme {movie_id}: {str(e)}")
        return None

Esta função coleta os IDs dos filmes mais bem avaliados (top rated), página por página. O número de páginas pode ser definido ao chamar a função. Cada página retorna uma lista de filmes, e seus IDs são armazenados em uma lista única.

    def get_movie_ids(pages):
        movie_ids = []
        for page in range(1, pages + 1):
            try:
                rate_limited_request()
                movies = movie.top_rated(page=page)
                movie_ids.extend([m.id for m in movies])
                print(f"Página {page} processada - {len(movies)} filmes")
            except Exception as e:
                print(f"Erro na página {page}: {str(e)}")
        return movie_ids

A função abaixo processa os filmes em lotes de tamanho definido (batch_size). Para cada filme, ela chama process_movie, e armazena os resultados válidos.

    def process_movie_batch(movie_ids, batch_size=20):
        results = []
        for i in range(0, len(movie_ids), batch_size):
            batch = movie_ids[i:i + batch_size]
            for movie_id in batch:
                result = process_movie(movie_id)
                if result:
                    results.append(result)
            print(f"Progresso: {len(results)} filmes processados")
        return results

Após processar os dados, esta função envia o conteúdo para um bucket S3, salvando o arquivo JSON em um caminho com base na data atual (ano/mês/dia). O nome do arquivo também inclui um timestamp Unix para evitar sobrescritas.

    def upload_to_s3(data, bucket, prefix):
        s3 = boto3.client('s3')
        now = datetime.now()
        date_path = f"{now.year}/{now.month:02d}/{now.day:02d}"
        
        try:
            s3.put_object(
                Bucket=bucket,
                Key=f"{prefix}/{date_path}/movies_{int(time.time())}.json",
                Body=json.dumps(data, ensure_ascii=False),
                ContentType='application/json'
            )
            print(f"Upload realizado com {len(data)} filmes")
        except Exception as e:
            print(f"Erro no upload: {str(e)}")

Por fim, esta é a função principal (lambda_handler), que pode ser usada tanto localmente quanto em um ambiente AWS Lambda. Ela inicia o processo completo: coleta os filmes, filtra os desejados, processa os dados e envia para o S3.

    def lambda_handler(event=None, context=None):
        start_time = time.time()
        processed_movies = []
        
        try:
            movie_ids = get_movie_ids(pages=40)  # Reduzido para teste
            processed_movies = process_movie_batch(movie_ids)
            upload_to_s3(processed_movies, "data-lake-do-murilo", "Raw/TMDB/JSON")
            
            print(f"Processamento concluído. Total: {len(processed_movies)} filmes")
            return {
                "status": "SUCCESS",
                "processed_movies": len(processed_movies),
                "execution_time": time.time() - start_time
            }
            
        except Exception as e:
            print(f"Erro fatal: {str(e)}")
            return {
                "status": "ERROR",
                "message": str(e),
                "processed_movies": len(processed_movies)
            }

Ao desenvolver este código tive muitas dificuldades com restrições nas requisições e formas de buscar os dados que eu iria analisar, por estes motivos precisei de bastante ajudas de inteligências artificiais para solucionar alguns problemas e melhorá-lo, entretanto, mesmo com este auxílio, consegui obter poucos filmes devido aos bloqueios.

7. Como este código precisa ser executado em uma função ***Lambda***, foi preciso preparar o ambiente para sua execução, isso inclui criar uma ***IAM Role*** com acesso completo ao **S3**, apresentado na figura:

![IAM Role S3FullAcess](../Evidencias/RoleS3FullAcess.webp)

8. Agora sim podemos criar a função, porém ainda é preciso adicionar uma *layer* para instalar as bibliotecas necessárias para a execução do código, sendo assim, a figura a seguir apresenta o *.zip* com as dependências utilizadas na *layer*:

![Arquivo .zip do layer](../Evidencias/bibliotecasLayer.webp)

9. Por fim, adicionamos o script na função *Lambda* e realizamos o teste, apresentado na figura abaixo:

![Função Lambda](../Evidencias/scriptLambda.webp)

Na imagem pode-se verificar a execução do script, entretanto o número de requisições está reduzido apenas para testes.

10. Após executar o *script* podemos verificar se o conteúdo do *JSON* está no *bucket*:

![JSON no Bucket](../Evidencias/JSONnoS3.webp)

11. Para ter certeza que os dados contidos no *JSON* estão corretos, também foi desenvolvido um pequeno *script* apenas para acessar os dados da ***API***:

![Dados do JSON](../Evidencias/scriptEtapa2.webp)



