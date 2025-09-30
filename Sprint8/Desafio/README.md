# Desafio

O desafio desta *Sprint* consistia em montar o ***Dashboard*** com os dados provenientes das 4 etapas anteriores do desafio final, apresentando um bom ***Storytelling*** com base na análise definida na primeira etapa do desafio.

# Etapas

1. A primeira coisa a se fazer após criar a conta no **Amazon QuickSight** foi decidir como seria a estrutura e posicionamento dos gráficos, portanto, como principal elemento do ***Dashboard***, foi idealizado um gráfico *Scatter* com um campo dinâmico utilizando um campo calculado, parâmetros e um *controller*.

![Gráfico Scatter](../Evidencias/PrimeiroGrafico.webp)

2. Após criar o gráfico, foi desenvolvido o campo calculado que seria utilizado pelo parâmetro.

![Dynamic Field](../Evidencias/DynamicField.webp)

Este campo utiliza um "*ifelse*" para verificar qual campo está selecionado no *Dropbox* e aplica o mesmo no gráfico.

3. Após então criar o parâmetro e o controlador temos podemos vizualizá-lo no topo da tela.

![Campo Dinâmico](../Evidencias/CampoDinamico.webp)

4. Com o gráfico principal pronto foi decidido que ***Dashboard*** seria dividido em 3 seções principais:

    * Gráfico principal e comparação de popularidade

    * Gráficos em linha comparando a nota média ao longo do tempo

    * Gráficos comparando a influência do gênero na nota média dos filmes

5. Para completar a primeira parte, foi desenvolvido outro campo calculado que divide a popularidade dos filmes em 3 categorias: baixa, média e alta.

![Popularidade Dividida](../Evidencias/PopularidadeDividida.webp)

6. Desta forma a primeira parte ficou como está na seguinte imagem:

![Parte 1](../Evidencias/GraficoFinal1.webp)

Ao vizualizar o gráfico, fica claro que a popularidade tem impacto direto na avaliação média de um filme, desta forma, podemos concluir que de forma natural um filme popular tende a ser melhor avaliado pelo público.

7. A segunda parte do ***Dashboard*** aborda um campo que o gráfico principal não consegue, o tempo, de tal modo, temos dois gráficos avaliando o total de votos e a média de votos por década, comparando a visibilidade e aceitação dos filmes ao longo dos anos.

![Parte 2](../Evidencias/GraficoFinal2.webp)

Analisando os gráficos, podemos concluir que, apesar do número de votos aumentar significativamente ao longo das décadas, os filmes antigos costumam ser mais bem avaliados, mesmo que com uma pequena diferença. Isso pode indicar que produções clássicas, embora tenham recebido menos votos pela menor quantidade de espectadores na época, mantêm uma qualidade reconhecida ao longo do tempo, enquanto filmes mais recentes, mesmo com maior popularidade, apresentam avaliações médias ligeiramente menores.

8. Por fim, a terceira parte do ***Dashboard*** aborda a influência do gênero na avaliação dos filmes, comparando os dois gêneros utilizados na análise: crime e guerra.

Para esta comparação, foi criado um campo dinâmico que agrupa todos os filmes que contêm um dos dois gêneros, já que os campos de gênero são multivalorados, segue o código para criação:

![Generos Agrupados](../Evidencias/GeneroPrincipal.webp)

Então os grádicos foram dispostos da seguinte maneira:

![Parte 3](../Evidencias/GraficoFinal3.webp)

Analisando os gráficos, percebe-se que filmes de crime além de possuírem maior orçamento, também são mais populares, uma vez que possuem muito mais votos, entretanto, a avaliação média destas categorias revela uma melhor avaliação dos filmes de guerra, contrastando com o segundo gráfico que indica que quanto maior a popularidade de um filme, melhor sua avaliação. Isso se deve provavelmente pois filmes de guerra, mesmo com menor alcance de público, tendem a ter narrativas mais impactantes e marcantes, o que gera uma percepção de qualidade maior entre os espectadores que os assistem, enquanto filmes de crime, apesar da popularidade, acabam recebendo avaliações mais diversas devido à grande quantidade de votos.

9. Com todas as partes prontas, o ***Dashboard*** final ficou da seguinte forma:

![Gráfico Completo](../Evidencias/GraficoCompleto.webp)



