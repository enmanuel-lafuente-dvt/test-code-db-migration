# Levantamiento Información Data - Transcripción

**Juan Carlos Basurto Davila**: Y urbano, pues iremos quizás incluyéndolos en las conversaciones, pero en principio esta primera reunión es la parte de levantamiento de información, no que está como una un primer paso importante, además de la generación de usuarios. Para que puedan o podamos valorar y estimar también los tiempos y el alcance, alcance a nivel de pipelines, de bueno, alcance también a nivel de reportes que al final van a tener que consumirse directamente o incluso que le. Entonces se van a traducir a no a. Pues a Google, no. Ahora me gustaría solo comenzar

**Jose Antonio PILARTES**: Yeah.

**Juan Carlos Basurto Davila**: mencionando que aquí hay 22 partes importantes en apuestas deportivas que lo tienen muchísimo más claro Pablo, sin embargo. . En la parte de apuestas deportivas hay 222 puntos documentados que tenemos al día de hoy, vale el primero. 70% de lo que tiene que ver con los pipelines. Han sido ya Fanny o K han sido. Ya migrados a data brix, entonces hay bastante código que yo entiendo que ustedes a ustedes se les ha pasado ya. Corríjanme si estoy equivocado, pero código de un repositorio, sí.

**Miguel Traspuesto**: Sí. Tenemos 1072 yo creo que era.

**Jose Antonio PILARTES**: Esos son sí, 1000 sí, 1078.

**Miguel Traspuesto**: Que nos pasó, nos pasó Albert. Alberto o Carlos, quién fue Alberto, creo. Bueno,

**Jose Antonio PILARTES**: Alberto, Alberto.

**Miguel Traspuesto**: pero si nos pasaron los Jones de Data Brisk, que son los que dentro de este alcance de la fase uno, los que se van a migrar dentro de Data Brok.

**Juan Carlos Basurto Davila**: Vale, Alberto.

**Miguel Traspuesto**: Alberto González se apellida este hombre.

**Jose Antonio PILARTES**: Sí.

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: The IT.

**Juan Carlos Basurto Davila**: Muy bien, eso cubre diferentes orígenes que tenemos

**Miguel Traspuesto**: Yeah.

**Juan Carlos Basurto Davila**: acá en el lado transaccional, que son el de BGT, que es SQL Server Dynamics. Este y se me escapa alguno más y a partir de ahí, pues tenemos que también mapear los otros orígenes de datos que, de hecho,

**Ignacio Varcaro**: Do you what?

**Juan Carlos Basurto Davila**: esperar a que Pablo se pueda unir para que pueda, pueda, digamos, mapearlos. Que sé que él tiene ya un Excel preparado para ello. Entonces lo primero sería probablemente pasarles ese Excel y también darles acceso a esos datos, ¿no?

**Miguel Traspuesto**: Sí, correcto. De hecho, la semana pasada, a principios Urbano os mandó un correo con un listado de documentos que si los tenéis nos vendría muy bien que tengamos acceso a ellos. Concretamente este caso de un Excel con todas las fuentes y tal seguramente que no esté ahí, pero si le incluyes dentro de la documentación, al final todo lo que consideréis que sea relevante. De cara a todo el proceso del flujo de datos es importante. Aún así, aunque no tuviésemos acceso a ese Excel, lo bueno es que como tenemos acceso al

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: código fuente, sí que podemos listar cada una de las de las fuentes, valga la redundancia, de datos que interviene este proyecto. Me suena así de memoria. ¿Que había un SQL Server, un Oracle, unas APIs externas estaba Dynamics?

**Juan Carlos Basurto Davila**: Ahora.

**Miguel Traspuesto**: ¿Dynamics te refieres a que a Business Central? ¿Puede ser, no?

**Juan Carlos Basurto Davila**: No recuerdan que está esto.

**Miguel Traspuesto**: Vale, nada, no te preocupes.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: pero sí sale lo podríamos sacar y si nos pasas ese Excel Pues mira maravilloso eso que tiempo que ganamos al final lo que sí ya que estamos hablando de este tema concreto me ha pedido me ha pedido Juan Carlos que

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: ¿Que os hago una pregunta concreta de estas fuentes, son alguna de ellas o todas o varias están on premise?

**Juan Carlos Basurto Davila**: Hay algunas que están en un premis, sí, es correcto.

**Miguel Traspuesto**: Vale, y otra SoundCloud.

**Juan Carlos Basurto Davila**: Y otras son cloud.

**Miguel Traspuesto**: ¿Tenéis identificadas cuáles con cuáles?

**Juan Carlos Basurto Davila**: Sí, o sea, eso debería pasar, nos Pablo en ese Excel,

**Miguel Traspuesto**: En ese.

**Juan Carlos Basurto Davila**: porque eso sí está identificado, sí.

**Miguel Traspuesto**: Vale, genial. Genial, vale.

**Juan Carlos Basurto Davila**: ¿Hay alguna distinción ahí porque es la?

**Jose Antonio PILARTES**: Bueno.

**Juan Carlos Basurto Davila**: La importancia de identificarlas así.

**Miguel Traspuesto**: vale Yo no tengo todo el contexto porque yo de infraestructura de redes no piloto

**Juan Carlos Basurto Davila**: Mhm. Yeah.

**Miguel Traspuesto**: tanto vale Yo soy Data pero se supone que tiene la configuración dentro de ccp de las redes para ir a un sitio o a otro suele ser un desafío en los clientes y depende de ¿Cómo estén hechos impacta? O sea, es una forma de arquitectura de la red, de ir primero por un sitio y luego por otro para llegar al final o no. Ya te digo, no sé exactamente la implicación técnica

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: que tiene por detrás. Es una pregunta que me ha hecho Juan Carlos hoy, porque suele ser eso un tema sensible y que es. Cuanto antes ellos lo conozcan y antes ellos puedan empezar a trabajar en esa arquitectura final de las VPNs, antes pueden ir pidiendo a vosotros que habilitéis conectividad entre origen y destino, y así el problema se solventa cuanto antes mejor.

**Juan Carlos Basurto Davila**: Muy bien.

**Miguel Traspuesto**: Simplemente es por no creo que sea un problema, igual estoy diciendo de más y no es cierto, vale, pero no creo que sea un problema técnico, sino más bien un problema de que es un punto sensible en cuanto a tiempo de que se gestione todo correctamente. Pero que técnicamente no creo que sea un problema, es más eso en la parte operativa.

**Juan Carlos Basurto Davila**: Vale, yo no creo tampoco que lo catalogaría como un problema, pero sí es cierto que es más complejo la conexión, por lo que yo sé que para un caso sí ha

**Miguel Traspuesto**: Mhm.

**Juan Carlos Basurto Davila**: tocado crear endpoints y gateways y demás para poder conectar de para empezar. De donde entiendo que va a estar Google por un lado y del otro lado donde va a estar este PS o bien on premise o el o sea, va a tener que dar más saltos técnicamente sí que es más complejo y como aquí está la gente de ciberseguridad, voy a tener quien estoy grabando lo que

**Miguel Traspuesto**: Hey.

**Juan Carlos Basurto Davila**: estoy diciendo con mayor razón voy a decir que todo va a estar muy seguro. No.

**Miguel Traspuesto**: Exacto.

**Enrique Guijarro Estival**: Sí.

**Juan Carlos Basurto Davila**: Vale, eso sí que no va, no va a haber ningún problema. Vale, entonces estos son los 2 archivos que ha pasado a Urbano, ¿verdad? Uno que es.

**Miguel Traspuesto**: Correct.

**Juan Carlos Basurto Davila**: Estoy aquí. Estas son las documentaciones, ¿no?

**Miguel Traspuesto**: Correcto, esto es un conjunto de. Recursos o información que nos viene bien tener si ya lo tenéis documentado y si no durante varias sesiones lo podemos ir descubriendo, , pero si ya lo tenéis documentado y tenéis por ahí un PDF de que habla de la

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: normativa cuenta datos que tenéis o los detalles de conexión con las fuentes o reglas de negocio KPIs etcétera que medís, que tenéis ya varios documentos con ello. a mí por personalmente luego ya estoy a su opinión personal me gusta más siempre tener documentación que me leo tranquilamente que una sesión de media hora una hora en la que puede que escapen cosas Entonces si tenéis información

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: asociada a estos temas y nos la podéis compartir dentro de ese De ese bloque de documentos que nos pasaréis cuando cuando ya tengamos el

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: usuario, pues mira, mejor que mejor. ¿Que no tenéis alguna parte? No pasa nada. Yo he estado con clientes que el estado ese eternamente estuvo en pending, o sea, que se puede hacer perfectamente también.

**Juan Carlos Basurto Davila**: Bueno, las malas noticias que aquí también la

**Miguel Traspuesto**: Please.

**Juan Carlos Basurto Davila**: mayor parte va a estar pendiente y hay que levantarla. De hecho, como alguien le comenté, creo que fue Carlos, Carlos, como que comenté después de la reunión, el kickoff. Hay mucho que lamentablemente no está documentado, pero este es un buen momento. De hecho, ya por fin, porque queríamos hacer este levantamiento de todos modos. Para obtener esta información, te voy a compartir. Bueno, de hecho, Ana, igual y voy a crear ahora un grupo de teams como habíamos planificado para que todos estemos en ese grupo y compartir esta esta información porque sí que hay cosas. Que probablemente caiga un poco más del lado de la plataforma y otras que evidentemente de seguridad, por ejemplo. Y hay cosas que están dentro de infra. ¿Hay cosas que están dentro del tema de repo, no? ¿Y obviamente lo de apuestas deportivas que hay que obtener, no? Vale. Bien, o k, entonces esto le vamos a dar una vuelta y enviar correo, bueno, un correo o compartirlo en el cualquier duda por el propio Tims. Yo creo que sirve mucho tener el Tims para compartir estas dudas. Hay otro documento, también veo que es tabla de mapeo. ¿Esto acá me lo leí rápido y me pareció más funcional, no? Este otro archivo que estoy mostrando.

**Jose Antonio PILARTES**: Ed.

**Juan Carlos Basurto Davila**: No, sí tiene, sí que tiene cuestiones técnicas, pero aquí, por ejemplo, dice cuál es el sector de actividad de la

**Miguel Traspuesto**: Y un poco de todo.

**Juan Carlos Basurto Davila**: organización empresarial del cliente, ¿no?

**Miguel Traspuesto**: Hay un poco de todo, está esto es lo que nosotros usamos como guía. que siempre nos gusta compartirlo con el cliente para que el trabajo sea colaborativo de cumplimentar todo esto y que intentamos cubrir todas las áreas,

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: desde una parte funcional a una parte de infraestructura, parte de datos, etcétera, etcétera. De hecho, idealmente hoy Debiéramos de salir de esta reunión que Jose es lo que tenía preparado con el primer bloque de preguntas con lo más respondido posible o al menos que sepáis

**Jose Antonio PILARTES**: Con la parte funcional. Y de negocio.

**Miguel Traspuesto**: lo que vamos a necesitar. Por ejemplo, hay una sección que es de casos de uso. O sea, una parte que este caso es de uso, pues igual no nos tenéis que contar ahora

**Juan Carlos Basurto Davila**: Para no.

**Miguel Traspuesto**: el detalle de todos los cambios de uso, pero si tenéis algunos objetivos a

**Juan Carlos Basurto Davila**: It's.

**Miguel Traspuesto**: cumplir con estas, o sea, con este proceso. compartirnos esos documentos o contárnoslo ahora porque lo que toque. Pero el objetivo es que durante esta sesión y unas futuras que tendremos podamos cumplimentar todo esto.

**Juan Carlos Basurto Davila**: Vale. Bien. Y es aquí está la respuesta, no la respuesta del cliente. Vale, entonces me dices que lo primero la objetivo de esta primera reunión o lo que esperaba en esta primera reunión es completar esta parte de introducción en contexto, ¿verdad?

**Miguel Traspuesto**: Todo lo que tiene un uno, un poco más.

**Juan Carlos Basurto Davila**: Vale, oh, OK, todo lo uno, vale. Vale, estoy tratando de que Pablo se una a la llamada.

**Miguel Traspuesto**: Jose, de verdad, ya me te prometo que ya me callo.

**Juan Carlos Basurto Davila**: And.

**Miguel Traspuesto**: No, no, no.

**Juan Carlos Basurto Davila**: No te preocupes. No problem.

**Jose Antonio PILARTES**: Bueno, vale, a ver, mientras tanto, si esperamos a Pablo, no lo que podríamos ir haciendo es ya marcar nuestras futuras secciones. Ese caso serían otras 2. Yo creo que viene de mí. ¿Que podíamos ver según la según los que estamos aquí, no?

**Juan Carlos Basurto Davila**: That. A.

**Jose Antonio PILARTES**: Prácticamente creo que sería la misma, la misma gente que aquí está para que

**Juan Carlos Basurto Davila**: Mm.

**Jose Antonio PILARTES**: podemos abordar temas, por ejemplo, de la parte de gobierno y seguridad. Creo que con lo que estamos aquí, creo que a lo mejor con uno, 2, otro de la parte de. ¿Ciberseguridad que lo tenga viene bien, no? Y además del equipo de data como tal, sería una sesión para esta y la otra sesión que tendríamos sería por parte de

**Juan Carlos Basurto Davila**: What?

**Jose Antonio PILARTES**: la arquitectura como tal. Esa también viene siendo la gente que está aquí, viene siendo igual.

**Juan Carlos Basurto Davila**: Algo. Okay.

**Jose Antonio PILARTES**: Entonces yo les voy a pedir que digamos más o menos qué día y qué rango de hora podemos marcar las otras 2 sesiones. ¿Para que se para que tengamos en cuenta en la futura convocatoria, no?

**Juan Carlos Basurto Davila**: Hola. Oh. Vale. Son dipton.

**Jose Antonio PILARTES**: Vale.

**Juan Carlos Basurto Davila**: Estoy hecho creando porque tengo estos este documento aquí, pero creo que es también importante que todos podamos acceder. Entonces de una vez estoy creando el grupo. Vale menos las personas que estamos aquí. Igual y les voy a agregar también a ustedes. a. Aquí. Segundo B. Sí. Ya ustedes también están agregados al grupo, por si acaso José Antonio Miguel Ángel, de modo que cuando tengan acceso a Teams

**Jose Antonio PILARTES**: Vale, perfecto.

**Juan Carlos Basurto Davila**: van a van a poder ver el grupo. Y hay un canal que se llama documentación. Yo creo que debería ser de otro tipo. Take iPhone. Vale, entonces, por si acaso. Aquí está. Esto es lo que he creado, este es el grupo y aquí está documentación que yo creo que aquí podemos. Hay un solo chat. Aquí GCPAD. Muchas siglas y luego aquí en compartida. Hay una carpeta, hecho la carpeta principal, documentos. ¿La documentación y aquí está el levantamiento de información que están estos 2 estos 2 archivos, vale? ¿Entendería entonces que? Por un lado. El archivo que estábamos revisando hace un momento. Ah, don't. ¿Podemos empezar a adherirnos entonces ya estas tareas, Sergio Enrique, si les parece bien? ¿Podrían ir ya trabajando en la parte de seguridad de compliance,

**Enrique Guijarro Estival**: Sí, es un problema.

**Juan Carlos Basurto Davila**: que imagino que cae en ustedes? Sí, perfecto.

**Enrique Guijarro Estival**: Sí, lo vemos nosotros.

**Juan Carlos Basurto Davila**: Perfecto, que tampoco veo que es mucho. Acá está bueno, donde caiga ahí la parte funcional. Todo lo que es funcional lo puedo ir trabajando junto con Ignacio. Vale. ¿Yo diría, qué cuál es la diferencia, por ejemplo, entre ingeniería? IT. Y arquitectura, por ejemplo. o. Pueden ir, lo pueden ir definiendo ustedes, pero un poco saber. BI Analytics, obviamente, sí.

**Miguel Traspuesto**: Is that it? Sí, ingeniería más ingeniería de datos, vale, por ejemplo, hay una, hay preguntas relativas a formas de conexión con las fuentes y CDCs y batch,

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: etcétera, a historificación, si si tenéis, queréis tener alguna cuenta historificada según el tipo de historificación que haya por el típico este Slow Chain SCD hecho Slow

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Chain Changing dimension y luego arquitectura es más redes,

**Juan Carlos Basurto Davila**: Mhm, ese sí.

**Miguel Traspuesto**: infraestructura, etcétera más máquina

**Jose Antonio PILARTES**: Es mapa parte de Infra como tal.

**Miguel Traspuesto**: Pero que son cierta información que a nosotros de lata nos es importante.

**Juan Carlos Basurto Davila**: Vale, pero esto es el Asys no que hay hoy día,

**Miguel Traspuesto**: Correcto.

**Juan Carlos Basurto Davila**: por ejemplo, en vale, y hay casos en los que evidentemente, como te comentaba, está por ejemplo en el SQL Server y luego Data Warehouse está dentro de estos sistemas SQL Server y luego hay paquetes SYS que aplican esto. Que ya han sido migrados, pero está en fase de validación en Databricks. Entonces el mapeo que voy a hacer va a ser en torno a Databricks, porque es lo que más claro lo tenemos si te parece adecuado. Bueno, sobre todo porque ustedes tienen el

**Miguel Traspuesto**: Good.

**Juan Carlos Basurto Davila**: código, no creo que es el último, pero finalmente el código que va a tener que pasarse a Dataproc, ¿no?

**Miguel Traspuesto**: Back.

**Juan Carlos Basurto Davila**: Vale. Esa información deberías haber sido elaborada por el equipo de proyecto. Correcto. Entonces, y si no, se le puede solicitar. De hecho, voy a hablar con Gonzalo Perales, que es quien ha tenido. Todo bastante claro para, pero esa es una parte. El otro 30% hay que hay que investigar sin cuál es qué otras cosas. Bueno, yo después me reúno con Pablo y lo veo, vale. DevOps, perdón, vamos en orden. BI Analytics también que cae sobre nosotros. Aquí veo cuáles son casos de usos prioritarios. Bueno. ¿Que será prioritario? Bueno, también Pablo, que aquí Pablo es.

**Miguel Traspuesto**: Esa aquí una cosa importante, piensa que este esta pregunta, por ejemplo, está relacionada con el tu vi que esperáis, es decir, una vez se termine no solamente esta fase del proyecto, sino las creo que eran cuatro fases no que teníais definidas ya a largo plazo. qué es lo que esperáis obtener de aquí a x tiempo no no con la migración de dataproc sino en general sabes de vuestra plataforma de datos que es lo que esperáis obtener que si tener un agente de ia que haga yo que sé un modelo predictivo de apuestas de no sé qué ¿Un pequeño dashboard que te diga la apuesta media en España en los partidos del Madrid, creo que por decirte cosas, sabes?

**Juan Carlos Basurto Davila**: Estamos hablando de los casos de uso.

**Miguel Traspuesto**: Sí, sí.

**Juan Carlos Basurto Davila**: Que bueno, aquí tendría que tendría que plantearlo de una manera menos más general, perdón, más general, que es que la intención en términos generales es migrar absolutamente toda la

**Miguel Traspuesto**: Gigi.

**Juan Carlos Basurto Davila**: arquitectura que se tiene hoy día con Microsoft. No, pero estoy hablando de paquetes, sí, estoy hablando de SQL Server. No como orígenes, obviamente, sino como la parte de todas las transformaciones. Me voy a saltar Databrix, voy a ignorar Databrix y voy a decir que lo que necesitamos es tener dentro, y aquí estoy hablando por Ana Belén, este tener en GCP. Todo lo necesario para poder cubrir lo que has mencionado, pues agentes no es un no es que es un agente para, sino que tema de agentes que no sea sencillo conectar aún con Power BI porque

**Miguel Traspuesto**: Sí.

**Juan Carlos Basurto Davila**: va a seguir siendo entiendo el la herramienta para dashboards, ¿no? Y para analítica en general, que entiendo que para ellos es BigQuery, pero no sé si eso es lo que estás buscando en un en un tipo de respuesta.

**Miguel Traspuesto**: Y básicamente si el hecho de tener dashboard de visualización en Power B, no tienes por qué decirme concretamente quiero el dashboard A, B, C y D, pero saber que ese va a ser un tipo de caso de uso. Lo mismo para nuestra gente,

**Juan Carlos Basurto Davila**: Bye.

**Miguel Traspuesto**: para modelos predictivos. Pa o cualquier otra cosa, al final. El resumen es. ¿Una vez tengas montado todo en BigQuery, qué es lo que quieres con ello?

**Juan Carlos Basurto Davila**: Por supuesto, no tú quieres. 1 segundo, voy.

**Miguel Traspuesto**: Es.

**Juan Carlos Basurto Davila**: A ver, desde el punto de vista de casos de uso, si bien aquí se pretende migrar solamente a un aplicativo, pero interesa saber toda la capacidad y toda la potencia que puede tener la plataforma Google. Entonces, ahí intentar el planteamiento es ser ambicioso. En este sentido, tener la arquitectura. De datos global con el flujo de entrada, teniendo en cuenta todas las posibles sabores de datos que se pueden tener en cualquier compañía, datos que residen en otros sistemas de terceros y se consumen vía APIs, dado datos que residen internamente y se consumen vía servicios, datos que están en Onprem, datos que están en cloud. Datos que están transformados, datos que no están transformados, pero también todas las posibles casos de uso a nivel de consumo y disponibilización de los datos. Entonces, en este sentido, el entorno puede ser fuente de datos de otros aplicativos, vale, o puede ser el repositorio de base para el consumo final por parte de los analistas de negocio. Entonces ahí. Tenemos que plantear distintas tipologías de servicios de datos. Tenemos que plantear la posibilidad de que el dato sea consumido mediante una herramienta analítica, como puede ser Power BI, y ver los distintos sabores de consumo en función de la volumetría, direct query o carga periódica en lo que es la capa semántica de Power BI. Pero también tiene que haber otros casos de uso de consumo de los datos, porque tenemos un equipo de analítica avanzada muy experimentado. Tenemos ya muchos modelos de analítica avanzada implementados. El negocio de poder es complejo, todo lo que es el negocio de juegos, apuestas y tal. Consume mucho de machine learning y consume mucho de modelos de simulación y modelos predictivos, de forma que probablemente el la información que se cargue de apuestas deportivas, más allá del consumo por parte de Power BI, sea actualmente consumida también por el equipo de analítica avanzada. Y luego también la posibilidad de proporcionar datos a otros aplicativos transaccionales vía push o pool, en el sentido de que también la posibilidad de que se implementen APIs de datos que proporcionen bajo petición datos concretos o grupos de información concretos. Donde también se tiene que tener en cuenta la posibilidad de que el volumen de datos sea grandes y sea necesario paginar, es decir, hacer peticiones por lotes de información. Entonces hay posibilidades todas, consumo por parte de terceros, consumo por parte interno, pero por otros aplicativos propios. Via push o vía pool, consumo por parte del equipo de analítica avanzada y consumo por parte de los analistas de datos. Son los principales casos de uso que hay, de forma que, bueno, en resumidas cuentas, los consumos típicos que una nueva, una plataforma de datos transformada puede proporcionar, vale, y posibilidad, obviamente, de ese autoservicio, de forma que se se puedan generar informes los usuarios de manera interactiva utilizando agentes. Quiero solo mencionar de que es poco complejo incluir todo esto en una celda de Excel, entonces como me explicó. O sea, lo tenéis ya grabado, pero si os surge cualquier duda, pues os os lo escribimos en cualquier momento o por el Teams preguntáis dudas concretas y ya os que tanto que tanto debemos debemos debemos este digamos explayarlo ahí en la en mi pregunta es que porque casos de uso, claro, uf, me puedo, me puedo aquí. ¿Me puedo ir de largo, no con casos de uso, cierran los ojos y me imagino maravillas, no vale?

**Miguel Traspuesto**: A ver, al final es el objetivo de este, eso es lo más prioritario y explayarte lo que consideres necesario para que nosotros lo llevemos a entender. Sí que es verdad que, bueno, esa pregunta en concreto en una celda de

**Juan Carlos Basurto Davila**: Hi.

**Miguel Traspuesto**: Excel va a ser dura, pero piensa que al final esto lo que nos sirve a nosotros. Es para escribir un documento que va a ser denso, ya os os pongo en preaviso, es un documento denso en el que ahí ya va se va a explayar más esa información, ¿vale?

**Juan Carlos Basurto Davila**: Bueno, lo más prioritario, consumo mediante la herramienta de

**Miguel Traspuesto**: Okay.

**Juan Carlos Basurto Davila**: reporting actualmente que tenemos en la compañía, que es Power Bi, consumo por parte de nuestros científicos de datos, vale, y consumo de terceros de aplicaciones terceras. Vía push o pool, es decir, te puedo dejar una tabla o un fichero o una vista para que tú lo consumas cuando consideres o cuando quieres consumirlo,

**Ignacio Varcaro**: No.

**Juan Carlos Basurto Davila**: me llamas a través de un API que de datos que haya construida sobre la plataforma y a esa petición, pues la plataforma responde. Oh. Muy importante la gobernanza de los datos. En este sentido, actualmente tenemos como herramienta de gobierno del dato purview, , pero hay que evaluar opciones dentro de lo que es la suite de Google.

**Miguel Traspuesto**: Mhm. Dentro de TCP tienes Nobles Catalog que está creciendo bastante en el último año ha cambiado un huevo aparte de que ha cambiado de nombre porque antes se llama Dataplex ahora se llama Nobles Catalog también el cómo funciona ha cambiado bastante antes estaba centrada en zonas y lagos Ahora está centrada en productos de datos. Tienes para definir metadatos a niveles de columna, tabla, dataset, etcétera. Tiene integrados flujos de solicitud de permisos, sirviéndote de la parte de acceso de GDP, el I a M, que si no os lo han contado ya. Os lo contarán cómo va en la parte de foundations,

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: pero básicamente ya el recurso, o sea, el acceso de GCP son 3 cosas: ¿quién hace qué y en dónde? Básicamente, pero ya os darán más detalles y eso la

**Juan Carlos Basurto Davila**: Mhm. Mhm. Vale, perfecto, pues sí, una sesión monográfica de Noblex catálogo

**Miguel Traspuesto**: que es propia de.

**Juan Carlos Basurto Davila**: sería interesante.

**Miguel Traspuesto**: Vale.

**Juan Carlos Basurto Davila**: Que ahí como veáis, si veis de organizarla a vosotros y presentarla a vosotros, si veis que eso es de lo que es el ámbito del proyecto, hablamos directamente con el equipo de Google y que lo organicen ellos.

**Miguel Traspuesto**: Sí, eso, a ver, por nuestro lado, no habrá problema en enseñároslo, pero yo personalmente. Me da rabia que esté grabado, pero bueno, personalmente ya que el producto de Google seguramente que los de Google te lo vayan a contar muchísimo mejor que lo

**Juan Carlos Basurto Davila**: En Cristo.

**Miguel Traspuesto**: que te pueda contar yo.

**Juan Carlos Basurto Davila**: Vale, hombre, obviamente estaréis invitados y podréis

**Miguel Traspuesto**: O.

**Juan Carlos Basurto Davila**: no solamente participar, sino hacer todas las preguntas que queráis al respecto, pero no queremos generaros trabajo más a

**Miguel Traspuesto**: Alright.

**Juan Carlos Basurto Davila**: más del que ya tenéis planificado. Y sé que toda toda demo o toda reunión de este tipo exige un trabajo previo de preparación que no es baladín. Un tema relevante,

**Miguel Traspuesto**: Perfect.

**Juan Carlos Basurto Davila**: la seguridad de la información. Es importante que la arquitectura del dato, más allá de la landing, son que la arquitectura del dato refleje. Los mecanismos de seguridad de la información en todos los niveles. ¿Y cuál es la recomendación? Es decir, puede haber seguridad a nivel capa frontal, puede haber seguridad a nivel modelo de datos. Luego está la seguridad también de los equipos de desarrollo, diferencial entre el entorno de QA y pro. y. Seguro que hay distintas opciones. Es importante que nos trasladéis cuál es la recomendada porque sea lo más robusta, pero también porque sea aquí pues de beneficio. Vale, o sea, tenemos que encontrar el equilibrio.

**Miguel Traspuesto**: Please me.

**Juan Carlos Basurto Davila**: El business case, ¿cuánto cuesta? ¿Cuánto le cuesta a Codere, bien sea por tema de licencias o por tema de consumo de la plataforma, y también responder a los requisitos de seguridad de la información que tiene el equipo de ciberseguridad y el equipo de compliance, vale?

**Miguel Traspuesto**: Sí, ahí dentro de dentro de alguna de las preguntas se se enfoca en esta parte y pero ahí, claro, os tendríais que decir. Lógicamente nos tenéis que decir vosotros dentro de vuestra estructura de datos, quién tiene acceso a qué, quién puede ver qué, qué usuarios tienen permisos para. Ver determinadas columnas y qué usuarios no por temas de información personal, de no de seguridad, de nombres o datos personales, etcétera. Eso al final es una cosa que nos tendríais que trasladar vosotros y ya

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: nosotros en función de vuestra necesidad, lo que tú dices,

**Juan Carlos Basurto Davila**: One.

**Miguel Traspuesto**: en función de del uso que se le va a dar. os haremos una recomendación de Pues si juntas el IAM de GCP con grupos de Google con RLS en BigQuery lo tienes todo y a coste de licencia de GCP o Pues esta otra cosa que será depende del caso de uso

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: Pero es al final, ahí dependemos mayormente. Como es lógico, al final sois vosotros los que controláis de esto, dependemos de que vosotros nos nos traspaséis ese conocimiento.

**Juan Carlos Basurto Davila**: Mhm. Pablo, hola, ¿cómo estás? Ya se ha unido la a la llamada,

**Miguel Traspuesto**: Okay.

**Pablo Martinez Arag&#243;n**: Mass.

**Juan Carlos Basurto Davila**: ¿cómo estás? Justo estábamos conversando acerca de

**Pablo Martinez Arag&#243;n**: Mhm.

**Juan Carlos Basurto Davila**: toda la información que tenemos que levantar y pasar a Debotin para que puedan primero establecer este alcance. no de. Y además, ya partirse de una base, primero de corrígeme si estoy equivocado, Miguel, pero también el la parte crítica que debe ser identificada y después priorizar, pues y después armar también ese cronograma de y los sprints, ¿verdad? Pero también va atado a una serie de otro tipo de preguntas funcionales y otras de acerca de objetivos, como por ejemplo. Bueno, estábamos hablando de los casos, está grabada la sesión de todos modos, pero hablábamos de los casos ahora. Que sí, que tienen que ver un poco más como un término un poco paraguas de la estrategia que tenemos a nivel de datos. Pero hay otras preguntas aquí más específicas acerca de identificación de orígenes y, por ejemplo, aquí la siguiente que decía qué lógica de negocio y cálculos KPI críticos se requieren. Es que bueno. Es que el asunto es que al final, al comienzo, no son tantos orígenes, pero el asunto es que son muchos pipelines, no son muchos pipelines y son muchos productos que finalmente se entregan como o bien como reportes o bien como dashboards, no? Y ahí sí que pintarlos todos. Por eso Pablo, es que es tan importante que estés en. En esta conversación. Así que, por ejemplo, ¿qué lógica de negocio y cálculos KPI críticos se requieren? Bueno, es que hay áreas, ¿no?

**Pablo Martinez Arag&#243;n**: Esta pregunta es muy amplia, yo KPIs críticos, vamos a ver.

**Juan Carlos Basurto Davila**: Sí.

**Pablo Martinez Arag&#243;n**: Eso es para que para el final de gol. No sé, el consumo a día de hoy esto, Miguel, lo hacemos con Carlos, esto con Power Bay. Vale, bueno, es decir, tenemos un modelo analítico, un cubo, vale, como puede ser un modo semántico Power Bay y consumimos la información en Power Bay. Dicho esto. Estamos auditados y esto se salió enérgico. Apuestas auditado a nivel normativo, con lo cual la parte de integración de los indicadores tiene que ser por sí o sí. Los modos analíticos se tienen que montar. ¿Por qué? Porque al final hay mucha parte de negocio que utiliza Power Bay y hay una parte de de financiera que tiene unos pocos de información, que es lo que auditoría está. Nos está controlando, vale que es la liquidación de flujo de ingresos y esto al final, en este ámbito tenemos que seguir la misma regla, no nos podemos saltar, vale, entonces yo aquí como recomendación, esto ya si queréis lo podemos ver y buscar soluciones si creéis que hay otro tipo de situaciones dentro de Google. Que se pueda mejorar, pero dicho esto, siempre es fácil mantener el ecosistema porque luego la que hace una autoría de cambio de sistema. O sea, esto no se queda solamente en muevo mi ecosistema de Microsoft a Uber, sino que hay más. Vale, entonces, y esto es algo que salió todo tiático, es algo importantísimo y muy crítico. Entonces, indicadores se tienen que mantener cómo están. Vale, a nivel de capa analítica se tiene que mantener exactamente igual. Vale, yo no los cambiaría. Si los cambiamos, habría que hacer una base de. De luego una teoría de indicar. ¿Cómo se ha cambiado el pipeline que es de resultado final,

**Miguel Traspuesto**: O.

**Pablo Martinez Arag&#243;n**: mismo que hay que esperar que es negocio? Vale, y esto no sé. Yeah. Mhm.

**Miguel Traspuesto**: El hecho de saber si tenemos, si podríamos tener acceso a un listado. de lo que todo lo que vosotros calculáis o por ejemplo lo que acabas de decir lo que tiene lo que os sale ahora es lo que tiene que salir por ahí una pregunta que

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: es la 11 sí nivel de desviación que consideráis relevante umbral o sea pues un 0, 001% y es relevante vosotros porque tiene que quedar clavado Pero es lo que te digo, lo que tenéis es lo que tenéis.

**Pablo Martinez Arag&#243;n**: No.

**Miguel Traspuesto**: No os vamos a decir de calcular otro KPI a menos a priori, a no es que hagamos algo super obvio de mira, podéis empezar a medir esto.

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: Vale, pero es eso el hecho de lo que ya tenéis. Es, básicamente. porque imagino que tengáis no serán dos o tres kpis tenéis un listado con su definición con Qué significa a nivel de negocio y Qué significa a nivel de datos de cualquier kpi porque significa no sé qué historias para los clientes pero que al final no deja de ser la media de la columna cuatro dividido, o sea, filtrado porque la columna 7 sea igual a fin. Pues esas definiciones,

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: esos qué significan los KPIs es lo que necesitamos en este caso.

**Pablo Martinez Arag&#243;n**: Y.

**Miguel Traspuesto**: Imagino que tengáis algo asociadas.

**Pablo Martinez Arag&#243;n**: Bueno, lo que intentamos o os lo pasamos, vale, porque aquí hay deportes de la parte analítica, vale,

**Miguel Traspuesto**: sí.

**Pablo Martinez Arag&#243;n**: que es la capa de consumo final y la parte por abajo, vale, que es la es decir dónde almacenas tu información a grabador que se sustenta la capa analítica. Vale, entonces son 2 partes que a día, están separadas. Vale, van conectados,

**Juan Carlos Basurto Davila**: No.

**Pablo Martinez Arag&#243;n**: finalmente el dato, pero están separadas y ahí y las fórmulas o la definición de los indicadores están en analítico en algún caso. Vale, pues yo te puedo sacar la las formulaciones que hay en el analítico, vale que sustentan por debajo hay mapeo de. Con unas tablas dentro de la warehouse y de ahí si queréis tirar hacia abajo. Okay. Yeah.

**Juan Carlos Basurto Davila**: Oh. Perdón, que estoy tratando de pintar algo para presentarlo y mostrarlo. A ver, yo creo que de en términos simples y generales, necesitamos identificar. Quizás 3. tres partes principales viendo desde top down no que al final del día Todo igual lo vamos a ir respondiendo con con tiempo pero básicamente entendería que necesitan entender Cuáles son los orígenes verdad mapear todos los orígenes mapear toda la parte de las transformaciones y finalmente productos o ya no la capa Gold no Y por acá también, probablemente los extras que voy a ponerlo de manera más horizontal, que es la parte de, por ejemplo, el gobernanza que no se ve. Ah. So, will you work you? Quizá no sé si es también infraestructura. Pero bueno, de momento de lo que entra dentro de data es esto. Estoy en lo correcto. Miguel Jose. Mapear.

**Miguel Traspuesto**: Sí, con a ver todo.

**Juan Carlos Basurto Davila**: Orígenes, transformaciones.

**Miguel Traspuesto**: Esto es a priori, orígenes. Así dicho de forma burda, vale. Orígenes va a ser el excel este que nos compartiréis con todas las fuentes. Transformaciones serán los los 1000 jobs

**Juan Carlos Basurto Davila**: Hey.

**Miguel Traspuesto**: que estamos migrando y productos, pues será el listado de casos de uso. Te podré construir o la parte de los que comentábamos ahora.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Correcto.

**Juan Carlos Basurto Davila**: Vale. No. Para ello nada, les contaba en la reunión Pablo que tienen ya un que tenemos ya identificados los orígenes, pero el otro día me mostrabas este Excel que tenías con. Con todos los orígenes, pues está BGT, que está Dynamics, que está no, y bueno, en específico, cuáles son los servidores, las bases de datos. Para que, porfa, nos compartas. ¿En o lo vamos armando el Excel este no? Y luego con eso mapeamos, como les contaba los orígenes. Luego las transformaciones en unas partes están los pipelines de Data Brix y lo otro están los pipelines. Que están con los paquetes CIS que, si no me equivoco, está en este servidor de apuestas deportivas que vimos el otro día. Pablo, ¿están ahí o necesitarían tener acceso al repueste donde están estos pipelines?

**Pablo Martinez Arag&#243;n**: A ver. Es que no sé, porque no sé de partir, aquí hay 2 cosas. Los pipelines que se están utilizando para la parte de acción de la tabris están disponibles en el de box.

**Juan Carlos Basurto Davila**: sí.

**Pablo Martinez Arag&#243;n**: De Core, vale, a esos se se pueden. ¿Tú has pedido a alta de Miguel de Jose y más gente del equipo de Botín?

**Juan Carlos Basurto Davila**: Sí, ya está.

**Pablo Martinez Arag&#243;n**: Vale, entonces vale, se le puede meter el grupo de seguridad de desarrolladores y ya te vendría acceso directamente a los propios, vale, entonces. Lo digo porque en las fases de migración, el que estamos vuestras, vale que estamos esto nota brix, vale, en este caso vuestros copes nota brix, entiendo. Entonces aquí entiendo que queréis los pailines data brix, es también no la parte de Asis.

**Miguel Traspuesto**: No exactamente.

**Juan Carlos Basurto Davila**: And. Mm.

**Miguel Traspuesto**: Una cosa es, o sea, en esta fase de ahora. Nosotros estamos interesados en saber el estado actual de vuestra plataforma de datos actual completo. independientemente de si luego dentro de lo que es dentro de cuatro semanas o

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: cinco ya empezamos a mirarlo de lata brix eso es la parte de implementación pero nosotros ahora Estamos interesados en todo lo que tenéis dentro de un par de

**Pablo Martinez Arag&#243;n**: Sí.

**Miguel Traspuesto**: semanas diseñaremos Desde nuestro punto de vista, todo lo que necesitáis tener. Y después de eso, en una primera fase, nos centraremos en migrar esa parte de DataBrix, pero es necesario o nos vamos, nos vendrá muy bien el hecho de que nos contéis lo máximo posible de vuestra plataforma de datos.

**Pablo Martinez Arag&#243;n**: Vale.

**Miguel Traspuesto**: Vale, porque así en fases venideras y en proyectos venideros la información ya la tenemos. El diseño ya está hecho, ya está pensado cómo se van a hacer las cosas. Por lo tanto,

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: van a ser más sencillas, aunque sí que estás en lo cierto de que ahora cuando llegue la. La parte de implementación, la parte de data se va a centrar solamente en DataBrics. Y traducido a tu pregunta concreta, si estamos interesados también en esa,

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: en ese otro código correcto, porque estamos interesados en todo.

**Pablo Martinez Arag&#243;n**: Vale.

**Miguel Traspuesto**: En todo lo que no quieres hacer eso, claro, allá.

**Pablo Martinez Arag&#243;n**: Vale, pues en principio, a ver, los proyectos de la parte de apuestas siendo sí se pueden exportar y darlos el acceso directamente al código. Vale,

**Miguel Traspuesto**: Sí.

**Pablo Martinez Arag&#243;n**: los paquetes, eso no es problema, vale, y luego. De la parte de analítica se puede hacer una. Varias formas o daros un acceso a un entorno de desarrollo para que me deis un poco la analítica sin datos, obviamente vacío, cascón, cascarón, básicamente. Os exporto básicamente lo que es el Jason de definición. Bueno, ahí que se llama la definición del propio cubo analítico. Ahí tenéis toda la definición, si se puede coger y exportar a otros sitios, básicamente. Si tenéis algún tipo, sabéis estos, entonces como queráis, eso me decís.

**Miguel Traspuesto**: Personalmente, si nos das acceso a las 2:00 cosas, mejor. Siempre prefiero, si se puede, lógicamente, si se siempre prefiero tener información por exceso que por deceso.

**Pablo Martinez Arag&#243;n**: Vale, bueno, pues entonces aparte de los proyectos se puede, a ver, la puedo pasar. Vale, Juan, ¿tú te acuerdas si Miguel iba a hacer un área para el proyecto? Y luego lo hago Bernal, esto Juan, vamos.

**Juan Carlos Basurto Davila**: Sí, Miguel Angel iba a ser, sí va a ser.

**Miguel Traspuesto**: No.

**Pablo Martinez Arag&#243;n**: Sí, de la calle, sí.

**Miguel Traspuesto**: Hello.

**Juan Carlos Basurto Davila**: Para no, yo creo que quedamos en que para empezar. Para y van a tener o van a tener o tienen ya usuarios de Codere, entonces en principio con usuarios de Codere ya pueden acceder directamente a todo.

**Pablo Martinez Arag&#243;n**: Sí, pero al final hablamos de la parte de box es la de la de BI ahí se le puede acceso al código. Pero vamos, que eso es bajarse de la solución. Lo digo por eso hoy también de propio

**Juan Carlos Basurto Davila**: Yeah.

**Pablo Martinez Arag&#243;n**: dentro del proyecto, vale que iba a quedar un team sexto de la Ángel, meter ahí básicamente la. No aprietas.

**Juan Carlos Basurto Davila**: De hecho, ya he creado el Teams.

**Pablo Martinez Arag&#243;n**: Sí, lo tienes.

**Juan Carlos Basurto Davila**: Sí, ya creo, espérate que te tengo que agregar también a ti. Aquí está apuestas deportivas, justo lo creí y acabo de.

**Pablo Martinez Arag&#243;n**: But...

**Juan Carlos Basurto Davila**: Ya estamos.

**Pablo Martinez Arag&#243;n**: Mario.

**Juan Carlos Basurto Davila**: Se supone. Thus. Al menos los que estamos aquí debería también este agregar a Miguel Angel. Todavía están, o sea, ya los usuarios de José Antonio,

**Pablo Martinez Arag&#243;n**: Mhm.

**Juan Carlos Basurto Davila**: de Miguel y de Ángel que están aquí en la llamada, ya están creados y aquí están. Están incluidos entonces aquí en principio de la documentación ya está esta carpeta compartida. De documentación. Y aquí. ¿Y qué pasa? Ah, que esto es jolín, que menso. Levantamiento de información y aquí están estos 2 archivos que tenemos que ir llenándolos. Aquí Pablo, lamentablemente aquí quien más contexto y conocimiento tienes es tú, eres tú y la otra persona que también lo tiene es Juan Carlos Tejada, pero yo imagino que Juan Carlos Tejada está a tope, ¿no? Con cuestiones. Como para ir viéndolo, ir llenándolo de a poco. Ahora estábamos,

**Pablo Martinez Arag&#243;n**: Y.

**Juan Carlos Basurto Davila**: por ejemplo, viendo que hay cosas que están del lado de ciberseguridad, otras que puedo yo contestar, por ejemplo, del área funcional, pero hay otros que son más específicos y técnicos que el conocimiento de los tienes o tubos o tejadas, entonces.

**Pablo Martinez Arag&#243;n**: Una pregunta, en esta este podemos saber quiénes tienen contesta, qué trabajo, qué cosas, porque es muy amplio. Le puedo poner quién quién tiene que quién tiene que ver aquí, porque a ver,

**Miguel Traspuesto**: Sí, o sea, en este espera.

**Pablo Martinez Arag&#243;n**: a ver aquí a la izquierda.

**Miguel Traspuesto**: En espero, en el otro, en el otro es el si se le enseña Juan

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Pablo, porfa, hay 2 pestañas, una de ellas es descripción de la documentación que nos va a venir bien y el otro es box es en la otra pestaña.

**Juan Carlos Basurto Davila**: I still.

**Miguel Traspuesto**: ¿Tienes ahí cada una de las áreas de las preguntas que hay en el de el otro Excel y qué persona queréis asignar a ese área, entonces estrictamente estrictamente

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: hablando? Y. Cada bloque de preguntas de cada área, lo que debería de responder o debería ser responsable la persona que está aquí descrita. Entiendo que no será el mismo la persona de negocio, que entiendo que en este caso va a caer más Juan Pablo que sobre la DBI, por ejemplo, o sobre la infraestructura no tiene por qué ser el mismo. Que a veces lo ha pasado, no puede serlo también.

**Juan Carlos Basurto Davila**: Juan Carlos, por si acaso, no Juan Pablo, mi nombre es monárquico. Y.

**Pablo Martinez Arag&#243;n**: Bueno, y Paula también es esto, papista.

**Miguel Traspuesto**: Ay, hostia, perdón, perdón.

**Juan Carlos Basurto Davila**: Bueno, Juan Pablo es más santo de yo. Juan Pablo tercero tendría que ser.

**Miguel Traspuesto**: Perdón, perdón.

**Pablo Martinez Arag&#243;n**: Pa pizza.

**Juan Carlos Basurto Davila**: Vale, a ver entonces aquí cómo nos dividimos, seguridad, cumplimiento, ya sabemos aquí. ¿Quién le va a caer esto?

**Pablo Martinez Arag&#243;n**: Hmm.

**Juan Carlos Basurto Davila**: Esto en principio no lo miren, pero Sergio, te voy a poner a ti.

**Sergio A. Rodriguez Martin**: Sing up.

**Juan Carlos Basurto Davila**: Y si no les molesta, voy a ponerle también Enrique. Vale. La parte arquitectura, Pablo, Pablo. En la situación, claro, la si, veía análisis que aquí. Bueno, voy a voy a hacer esto más fácil. Pablo, Pablo, Pablo, Pablo, no es broma.

**Pablo Martinez Arag&#243;n**: Pablo Pablo Pablo.

**Juan Carlos Basurto Davila**: Pablo siempre está ahí presente. Yo me puedo encargar de responder esto,

**Pablo Martinez Arag&#243;n**: Y.

**Juan Carlos Basurto Davila**: esta parte funcional que igual adivinen con quién voy a tener que hablar con Pablo, la parte de Vox infraestructura. De hecho, esto cae más sobre Infra, obviamente, pero voy a pedirle a Ignacio entonces. Que persiga su.

**Ignacio Varcaro**: Vale, perfecto.

**Juan Carlos Basurto Davila**: ¿Y otros, otros qué es?

**Miguel Traspuesto**: Si hay alguna otra persona, si el equipo es muy grande,

**Juan Carlos Basurto Davila**: Good.

**Miguel Traspuesto**: como es vuestro caso, pues otras personas que se puedan meter de diferentes áreas o parte de.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Por ejemplo, de. de financiero, por ejemplo, o alguien que sea específico de gobierno del dato o O alguien que sea, no seguridad, ya hay un bloque, pero algún otro bloque no identificado aquí, que vosotros sí tengáis identificado y tal vez tiene sentido que nosotros redirijamos las preguntas a ese alguien.

**Juan Carlos Basurto Davila**: Bueno. Bueno, entonces de momento a quien le cae este guante, como decimos nosotros, es a mí, y voy pensando a que otros más, vale,

**Miguel Traspuesto**: Un. Bye.

**Ignacio Varcaro**: Juan Carlos, sin querés ponerme a mí en lo funcional y

**Juan Carlos Basurto Davila**: y digo que sí.

**Ignacio Varcaro**: en otros también ni te hago de backup, así te ayudo.

**Juan Carlos Basurto Davila**: Vale, sí. Vale. Sí, gracias.

**Ignacio Varcaro**: Estamos juntos y ya está.

**Juan Carlos Basurto Davila**: Muy bien.

**Miguel Traspuesto**: Y si os es más cómodo una cosa si os es más cómodo eh en vez de hacerlo en offline responder las preguntas etcétera etcétera si os es más cómodo prepararos un poco así la la idea de por dónde van a ir los tiros y hacemos una reunión hablamos y nos vais contando y luego ya A modo conversación. Que vayan saliendo los temas también vale.

**Juan Carlos Basurto Davila**: Vale. Muy bien, ¿cuándo podríamos reunirnos? Ya estamos sobre el tiempo, pero cuándo podríamos reunirnos la próxima vez para continuar viendo esto y esperando que ya podamos ir avanzando. ¿Sabía bien el miércoles? Jueves, miércoles, miércoles, 1 hora también,

**Miguel Traspuesto**: Miércoles.

**Juan Carlos Basurto Davila**: porque me imagino que pueden haber muchas preguntas de diferente índole. y.

**Miguel Traspuesto**: And. Correcto, sí. Miércoles por mi parte, alrededor de las 12:00 es bien 11:30, de 12:30 a 12:30 o de 12 a una, de 2 a 3, de 2:30 a 3:30.

**Juan Carlos Basurto Davila**: Right.

**Ignacio Varcaro**: Yeah.

**Miguel Traspuesto**: Por mí es bien.

**Juan Carlos Basurto Davila**: Te voy a Te voy a lo único que te voy a decir, este Miguel, es lo siento mucho, pero va a depender un poquito también de nosotros de cómo estamos nosotros con el

**Miguel Traspuesto**: sí, 2.

**Juan Carlos Basurto Davila**: tiempo que estamos más ocupados que Papá Noel en la vida. Entonces sí.

**Miguel Traspuesto**: Correcto, lo que te quiero decir es que yo tengo,

**Ignacio Varcaro**: No.

**Miguel Traspuesto**: voy sobrado despacio al final lo que vosotros necesitéis.

**Juan Carlos Basurto Davila**: Que envidia que te tengo, que envidia que te tengo.

**Miguel Traspuesto**: Hay días que no, hoy, por ejemplo, no iba tan sobrado,

**Juan Carlos Basurto Davila**: No.

**Miguel Traspuesto**: pero el miércoles de momento no se me ha complicado.

**Juan Carlos Basurto Davila**: Mad. Les cae bien de 3 a cuatro, no, pero igual Sergio Enrique el miércoles.

**Enrique Guijarro Estival**: Diría que el miércoles 3 a cuatro no tenemos.

**Sergio A. Rodriguez Martin**: Miércoles de 3 a cuatro. Mhm. Justo.

**Juan Carlos Basurto Davila**: Pero yo creo que, o sea, no es por decir que lo que ustedes es fácil, pero creo que es más llevadero, no de las preguntas. Y si no,

**Ignacio Varcaro**: No.

**Juan Carlos Basurto Davila**: pues me dicen, me dicen si es que hay algo y yo actúo como su. ¿Como su mensaje, vale?

**Enrique Guijarro Estival**: Sobre nuestro lado de disponibilidad miércoles y jueves más complicado esta

**Juan Carlos Basurto Davila**: Vale.

**Enrique Guijarro Estival**: semana.

**Juan Carlos Basurto Davila**: Bueno, pero no se preocupen que nosotros igual

**Enrique Guijarro Estival**: Y.

**Juan Carlos Basurto Davila**: me coordino con ustedes para extender las preguntas. Si pueden aquí dentro del Excel, tienen alguna pregunta,

**Enrique Guijarro Estival**: Bueno.

**Juan Carlos Basurto Davila**: también podrían ponerlo como nota, porfa, una nota, ahí si es que tienen alguna pregunta y ahí la le vamos, vale.

**Enrique Guijarro Estival**: Sí. Sí. Sí, le echamos un vistazo a todo y lo vemos.

**Juan Carlos Basurto Davila**: Vale, ya me está llamando hasta así en la próxima reunión. Bueno, los tengo que dejar porque ya tengo otra

**Enrique Guijarro Estival**: Y.

**Ignacio Varcaro**: What?

**Enrique Guijarro Estival**: Mhm.

**Juan Carlos Basurto Davila**: reunión ahorita. Entonces, vale, muchas gracias.

**Miguel Traspuesto**: Either problem. A vosotros, a vosotros.

**Jose Antonio PILARTES**: Bueno, a vosotros, bueno, luego.

**Miguel Traspuesto**: Buen día, venga, chao, chao, chao.

**Sergio A. Rodriguez Martin**: Hasta luego, buen día, chao.

**Pablo Martinez Arag&#243;n**: Hasta luego.
