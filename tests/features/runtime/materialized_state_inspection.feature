Feature: Bounded typed materialized relay inspection
  @materialized_state_inspection
  Scenario Outline: An empty materialized relay has a typed empty JSON inspection
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /entity/name = "events"
      /table = "record"
      /rows = 0
      """
    And the last typed state inspection is empty
    When the CLI successfully executes this JSON inspection
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /entity/name = "events"
      /table = "record"
      /rows = 0
      /outcome = "table"
      """
    When the CLI refuses this JSON inspection
      """
      SHOW RELAY absent MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /entity/name = "absent"
      /outcome = "rejected"
      /rejection = "unknown_entity"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @materialized_state_inspection
  Scenario Outline: A read whose JSON message exceeds the session's string bound is refused as too large while its text is answered on a cluster of <cluster_size>
    Given node-1 starts with session-string-bytes = 64KiB
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, a I64, b I64, c I64, d I64, e I64, f I64, g I64, h I64, i I64, j I64, k I64, l I64, m I64, n I64, o I64, p I64, q I64, r I64, s I64, t I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, a integer, b integer, c integer, d integer, e integer, f integer, g integer, h integer, i integer, j integer, k integer, l integer, m integer, n integer, o integer, p integer, q integer, r integer, s integer, t integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge bounded-message-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payloads are posted concurrently to host "bounded-message-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"t01","a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12,"m":13,"n":14,"o":15,"p":16,"q":17,"r":18,"s":19,"t":20}
      {"tenant":"t02","a":2,"b":4,"c":6,"d":8,"e":10,"f":12,"g":14,"h":16,"i":18,"j":20,"k":22,"l":24,"m":26,"n":28,"o":30,"p":32,"q":34,"r":36,"s":38,"t":40}
      {"tenant":"t03","a":3,"b":6,"c":9,"d":12,"e":15,"f":18,"g":21,"h":24,"i":27,"j":30,"k":33,"l":36,"m":39,"n":42,"o":45,"p":48,"q":51,"r":54,"s":57,"t":60}
      {"tenant":"t04","a":4,"b":8,"c":12,"d":16,"e":20,"f":24,"g":28,"h":32,"i":36,"j":40,"k":44,"l":48,"m":52,"n":56,"o":60,"p":64,"q":68,"r":72,"s":76,"t":80}
      {"tenant":"t05","a":5,"b":10,"c":15,"d":20,"e":25,"f":30,"g":35,"h":40,"i":45,"j":50,"k":55,"l":60,"m":65,"n":70,"o":75,"p":80,"q":85,"r":90,"s":95,"t":100}
      {"tenant":"t06","a":6,"b":12,"c":18,"d":24,"e":30,"f":36,"g":42,"h":48,"i":54,"j":60,"k":66,"l":72,"m":78,"n":84,"o":90,"p":96,"q":102,"r":108,"s":114,"t":120}
      {"tenant":"t07","a":7,"b":14,"c":21,"d":28,"e":35,"f":42,"g":49,"h":56,"i":63,"j":70,"k":77,"l":84,"m":91,"n":98,"o":105,"p":112,"q":119,"r":126,"s":133,"t":140}
      {"tenant":"t08","a":8,"b":16,"c":24,"d":32,"e":40,"f":48,"g":56,"h":64,"i":72,"j":80,"k":88,"l":96,"m":104,"n":112,"o":120,"p":128,"q":136,"r":144,"s":152,"t":160}
      {"tenant":"t09","a":9,"b":18,"c":27,"d":36,"e":45,"f":54,"g":63,"h":72,"i":81,"j":90,"k":99,"l":108,"m":117,"n":126,"o":135,"p":144,"q":153,"r":162,"s":171,"t":180}
      {"tenant":"t10","a":10,"b":20,"c":30,"d":40,"e":50,"f":60,"g":70,"h":80,"i":90,"j":100,"k":110,"l":120,"m":130,"n":140,"o":150,"p":160,"q":170,"r":180,"s":190,"t":200}
      {"tenant":"t11","a":11,"b":22,"c":33,"d":44,"e":55,"f":66,"g":77,"h":88,"i":99,"j":110,"k":121,"l":132,"m":143,"n":154,"o":165,"p":176,"q":187,"r":198,"s":209,"t":220}
      {"tenant":"t12","a":12,"b":24,"c":36,"d":48,"e":60,"f":72,"g":84,"h":96,"i":108,"j":120,"k":132,"l":144,"m":156,"n":168,"o":180,"p":192,"q":204,"r":216,"s":228,"t":240}
      {"tenant":"t13","a":13,"b":26,"c":39,"d":52,"e":65,"f":78,"g":91,"h":104,"i":117,"j":130,"k":143,"l":156,"m":169,"n":182,"o":195,"p":208,"q":221,"r":234,"s":247,"t":260}
      {"tenant":"t14","a":14,"b":28,"c":42,"d":56,"e":70,"f":84,"g":98,"h":112,"i":126,"j":140,"k":154,"l":168,"m":182,"n":196,"o":210,"p":224,"q":238,"r":252,"s":266,"t":280}
      {"tenant":"t15","a":15,"b":30,"c":45,"d":60,"e":75,"f":90,"g":105,"h":120,"i":135,"j":150,"k":165,"l":180,"m":195,"n":210,"o":225,"p":240,"q":255,"r":270,"s":285,"t":300}
      {"tenant":"t16","a":16,"b":32,"c":48,"d":64,"e":80,"f":96,"g":112,"h":128,"i":144,"j":160,"k":176,"l":192,"m":208,"n":224,"o":240,"p":256,"q":272,"r":288,"s":304,"t":320}
      {"tenant":"t17","a":17,"b":34,"c":51,"d":68,"e":85,"f":102,"g":119,"h":136,"i":153,"j":170,"k":187,"l":204,"m":221,"n":238,"o":255,"p":272,"q":289,"r":306,"s":323,"t":340}
      {"tenant":"t18","a":18,"b":36,"c":54,"d":72,"e":90,"f":108,"g":126,"h":144,"i":162,"j":180,"k":198,"l":216,"m":234,"n":252,"o":270,"p":288,"q":306,"r":324,"s":342,"t":360}
      {"tenant":"t19","a":19,"b":38,"c":57,"d":76,"e":95,"f":114,"g":133,"h":152,"i":171,"j":190,"k":209,"l":228,"m":247,"n":266,"o":285,"p":304,"q":323,"r":342,"s":361,"t":380}
      {"tenant":"t20","a":20,"b":40,"c":60,"d":80,"e":100,"f":120,"g":140,"h":160,"i":180,"j":200,"k":220,"l":240,"m":260,"n":280,"o":300,"p":320,"q":340,"r":360,"s":380,"t":400}
      {"tenant":"t21","a":21,"b":42,"c":63,"d":84,"e":105,"f":126,"g":147,"h":168,"i":189,"j":210,"k":231,"l":252,"m":273,"n":294,"o":315,"p":336,"q":357,"r":378,"s":399,"t":420}
      {"tenant":"t22","a":22,"b":44,"c":66,"d":88,"e":110,"f":132,"g":154,"h":176,"i":198,"j":220,"k":242,"l":264,"m":286,"n":308,"o":330,"p":352,"q":374,"r":396,"s":418,"t":440}
      {"tenant":"t23","a":23,"b":46,"c":69,"d":92,"e":115,"f":138,"g":161,"h":184,"i":207,"j":230,"k":253,"l":276,"m":299,"n":322,"o":345,"p":368,"q":391,"r":414,"s":437,"t":460}
      {"tenant":"t24","a":24,"b":48,"c":72,"d":96,"e":120,"f":144,"g":168,"h":192,"i":216,"j":240,"k":264,"l":288,"m":312,"n":336,"o":360,"p":384,"q":408,"r":432,"s":456,"t":480}
      {"tenant":"t25","a":25,"b":50,"c":75,"d":100,"e":125,"f":150,"g":175,"h":200,"i":225,"j":250,"k":275,"l":300,"m":325,"n":350,"o":375,"p":400,"q":425,"r":450,"s":475,"t":500}
      {"tenant":"t26","a":26,"b":52,"c":78,"d":104,"e":130,"f":156,"g":182,"h":208,"i":234,"j":260,"k":286,"l":312,"m":338,"n":364,"o":390,"p":416,"q":442,"r":468,"s":494,"t":520}
      {"tenant":"t27","a":27,"b":54,"c":81,"d":108,"e":135,"f":162,"g":189,"h":216,"i":243,"j":270,"k":297,"l":324,"m":351,"n":378,"o":405,"p":432,"q":459,"r":486,"s":513,"t":540}
      {"tenant":"t28","a":28,"b":56,"c":84,"d":112,"e":140,"f":168,"g":196,"h":224,"i":252,"j":280,"k":308,"l":336,"m":364,"n":392,"o":420,"p":448,"q":476,"r":504,"s":532,"t":560}
      {"tenant":"t29","a":29,"b":58,"c":87,"d":116,"e":145,"f":174,"g":203,"h":232,"i":261,"j":290,"k":319,"l":348,"m":377,"n":406,"o":435,"p":464,"q":493,"r":522,"s":551,"t":580}
      {"tenant":"t30","a":30,"b":60,"c":90,"d":120,"e":150,"f":180,"g":210,"h":240,"i":270,"j":300,"k":330,"l":360,"m":390,"n":420,"o":450,"p":480,"q":510,"r":540,"s":570,"t":600}
      {"tenant":"t31","a":31,"b":62,"c":93,"d":124,"e":155,"f":186,"g":217,"h":248,"i":279,"j":310,"k":341,"l":372,"m":403,"n":434,"o":465,"p":496,"q":527,"r":558,"s":589,"t":620}
      {"tenant":"t32","a":32,"b":64,"c":96,"d":128,"e":160,"f":192,"g":224,"h":256,"i":288,"j":320,"k":352,"l":384,"m":416,"n":448,"o":480,"p":512,"q":544,"r":576,"s":608,"t":640}
      {"tenant":"t33","a":33,"b":66,"c":99,"d":132,"e":165,"f":198,"g":231,"h":264,"i":297,"j":330,"k":363,"l":396,"m":429,"n":462,"o":495,"p":528,"q":561,"r":594,"s":627,"t":660}
      {"tenant":"t34","a":34,"b":68,"c":102,"d":136,"e":170,"f":204,"g":238,"h":272,"i":306,"j":340,"k":374,"l":408,"m":442,"n":476,"o":510,"p":544,"q":578,"r":612,"s":646,"t":680}
      {"tenant":"t35","a":35,"b":70,"c":105,"d":140,"e":175,"f":210,"g":245,"h":280,"i":315,"j":350,"k":385,"l":420,"m":455,"n":490,"o":525,"p":560,"q":595,"r":630,"s":665,"t":700}
      {"tenant":"t36","a":36,"b":72,"c":108,"d":144,"e":180,"f":216,"g":252,"h":288,"i":324,"j":360,"k":396,"l":432,"m":468,"n":504,"o":540,"p":576,"q":612,"r":648,"s":684,"t":720}
      {"tenant":"t37","a":37,"b":74,"c":111,"d":148,"e":185,"f":222,"g":259,"h":296,"i":333,"j":370,"k":407,"l":444,"m":481,"n":518,"o":555,"p":592,"q":629,"r":666,"s":703,"t":740}
      {"tenant":"t38","a":38,"b":76,"c":114,"d":152,"e":190,"f":228,"g":266,"h":304,"i":342,"j":380,"k":418,"l":456,"m":494,"n":532,"o":570,"p":608,"q":646,"r":684,"s":722,"t":760}
      {"tenant":"t39","a":39,"b":78,"c":117,"d":156,"e":195,"f":234,"g":273,"h":312,"i":351,"j":390,"k":429,"l":468,"m":507,"n":546,"o":585,"p":624,"q":663,"r":702,"s":741,"t":780}
      {"tenant":"t40","a":40,"b":80,"c":120,"d":160,"e":200,"f":240,"g":280,"h":320,"i":360,"j":400,"k":440,"l":480,"m":520,"n":560,"o":600,"p":640,"q":680,"r":720,"s":760,"t":800}
      {"tenant":"t41","a":41,"b":82,"c":123,"d":164,"e":205,"f":246,"g":287,"h":328,"i":369,"j":410,"k":451,"l":492,"m":533,"n":574,"o":615,"p":656,"q":697,"r":738,"s":779,"t":820}
      {"tenant":"t42","a":42,"b":84,"c":126,"d":168,"e":210,"f":252,"g":294,"h":336,"i":378,"j":420,"k":462,"l":504,"m":546,"n":588,"o":630,"p":672,"q":714,"r":756,"s":798,"t":840}
      {"tenant":"t43","a":43,"b":86,"c":129,"d":172,"e":215,"f":258,"g":301,"h":344,"i":387,"j":430,"k":473,"l":516,"m":559,"n":602,"o":645,"p":688,"q":731,"r":774,"s":817,"t":860}
      {"tenant":"t44","a":44,"b":88,"c":132,"d":176,"e":220,"f":264,"g":308,"h":352,"i":396,"j":440,"k":484,"l":528,"m":572,"n":616,"o":660,"p":704,"q":748,"r":792,"s":836,"t":880}
      {"tenant":"t45","a":45,"b":90,"c":135,"d":180,"e":225,"f":270,"g":315,"h":360,"i":405,"j":450,"k":495,"l":540,"m":585,"n":630,"o":675,"p":720,"q":765,"r":810,"s":855,"t":900}
      {"tenant":"t46","a":46,"b":92,"c":138,"d":184,"e":230,"f":276,"g":322,"h":368,"i":414,"j":460,"k":506,"l":552,"m":598,"n":644,"o":690,"p":736,"q":782,"r":828,"s":874,"t":920}
      {"tenant":"t47","a":47,"b":94,"c":141,"d":188,"e":235,"f":282,"g":329,"h":376,"i":423,"j":470,"k":517,"l":564,"m":611,"n":658,"o":705,"p":752,"q":799,"r":846,"s":893,"t":940}
      {"tenant":"t48","a":48,"b":96,"c":144,"d":192,"e":240,"f":288,"g":336,"h":384,"i":432,"j":480,"k":528,"l":576,"m":624,"n":672,"o":720,"p":768,"q":816,"r":864,"s":912,"t":960}
      {"tenant":"t49","a":49,"b":98,"c":147,"d":196,"e":245,"f":294,"g":343,"h":392,"i":441,"j":490,"k":539,"l":588,"m":637,"n":686,"o":735,"p":784,"q":833,"r":882,"s":931,"t":980}
      {"tenant":"t50","a":50,"b":100,"c":150,"d":200,"e":250,"f":300,"g":350,"h":400,"i":450,"j":500,"k":550,"l":600,"m":650,"n":700,"o":750,"p":800,"q":850,"r":900,"s":950,"t":1000}
      {"tenant":"t51","a":51,"b":102,"c":153,"d":204,"e":255,"f":306,"g":357,"h":408,"i":459,"j":510,"k":561,"l":612,"m":663,"n":714,"o":765,"p":816,"q":867,"r":918,"s":969,"t":1020}
      {"tenant":"t52","a":52,"b":104,"c":156,"d":208,"e":260,"f":312,"g":364,"h":416,"i":468,"j":520,"k":572,"l":624,"m":676,"n":728,"o":780,"p":832,"q":884,"r":936,"s":988,"t":1040}
      {"tenant":"t53","a":53,"b":106,"c":159,"d":212,"e":265,"f":318,"g":371,"h":424,"i":477,"j":530,"k":583,"l":636,"m":689,"n":742,"o":795,"p":848,"q":901,"r":954,"s":1007,"t":1060}
      {"tenant":"t54","a":54,"b":108,"c":162,"d":216,"e":270,"f":324,"g":378,"h":432,"i":486,"j":540,"k":594,"l":648,"m":702,"n":756,"o":810,"p":864,"q":918,"r":972,"s":1026,"t":1080}
      {"tenant":"t55","a":55,"b":110,"c":165,"d":220,"e":275,"f":330,"g":385,"h":440,"i":495,"j":550,"k":605,"l":660,"m":715,"n":770,"o":825,"p":880,"q":935,"r":990,"s":1045,"t":1100}
      {"tenant":"t56","a":56,"b":112,"c":168,"d":224,"e":280,"f":336,"g":392,"h":448,"i":504,"j":560,"k":616,"l":672,"m":728,"n":784,"o":840,"p":896,"q":952,"r":1008,"s":1064,"t":1120}
      {"tenant":"t57","a":57,"b":114,"c":171,"d":228,"e":285,"f":342,"g":399,"h":456,"i":513,"j":570,"k":627,"l":684,"m":741,"n":798,"o":855,"p":912,"q":969,"r":1026,"s":1083,"t":1140}
      {"tenant":"t58","a":58,"b":116,"c":174,"d":232,"e":290,"f":348,"g":406,"h":464,"i":522,"j":580,"k":638,"l":696,"m":754,"n":812,"o":870,"p":928,"q":986,"r":1044,"s":1102,"t":1160}
      {"tenant":"t59","a":59,"b":118,"c":177,"d":236,"e":295,"f":354,"g":413,"h":472,"i":531,"j":590,"k":649,"l":708,"m":767,"n":826,"o":885,"p":944,"q":1003,"r":1062,"s":1121,"t":1180}
      {"tenant":"t60","a":60,"b":120,"c":180,"d":240,"e":300,"f":360,"g":420,"h":480,"i":540,"j":600,"k":660,"l":720,"m":780,"n":840,"o":900,"p":960,"q":1020,"r":1080,"s":1140,"t":1200}
      {"tenant":"t61","a":61,"b":122,"c":183,"d":244,"e":305,"f":366,"g":427,"h":488,"i":549,"j":610,"k":671,"l":732,"m":793,"n":854,"o":915,"p":976,"q":1037,"r":1098,"s":1159,"t":1220}
      {"tenant":"t62","a":62,"b":124,"c":186,"d":248,"e":310,"f":372,"g":434,"h":496,"i":558,"j":620,"k":682,"l":744,"m":806,"n":868,"o":930,"p":992,"q":1054,"r":1116,"s":1178,"t":1240}
      {"tenant":"t63","a":63,"b":126,"c":189,"d":252,"e":315,"f":378,"g":441,"h":504,"i":567,"j":630,"k":693,"l":756,"m":819,"n":882,"o":945,"p":1008,"q":1071,"r":1134,"s":1197,"t":1260}
      {"tenant":"t64","a":64,"b":128,"c":192,"d":256,"e":320,"f":384,"g":448,"h":512,"i":576,"j":640,"k":704,"l":768,"m":832,"n":896,"o":960,"p":1024,"q":1088,"r":1152,"s":1216,"t":1280}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"t01"},"fields":{"tenant":"t01","a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12,"m":13,"n":14,"o":15,"p":16,"q":17,"r":18,"s":19,"t":20}}
      {"branch":{"tenant":"t02"},"fields":{"tenant":"t02","a":2,"b":4,"c":6,"d":8,"e":10,"f":12,"g":14,"h":16,"i":18,"j":20,"k":22,"l":24,"m":26,"n":28,"o":30,"p":32,"q":34,"r":36,"s":38,"t":40}}
      {"branch":{"tenant":"t03"},"fields":{"tenant":"t03","a":3,"b":6,"c":9,"d":12,"e":15,"f":18,"g":21,"h":24,"i":27,"j":30,"k":33,"l":36,"m":39,"n":42,"o":45,"p":48,"q":51,"r":54,"s":57,"t":60}}
      {"branch":{"tenant":"t04"},"fields":{"tenant":"t04","a":4,"b":8,"c":12,"d":16,"e":20,"f":24,"g":28,"h":32,"i":36,"j":40,"k":44,"l":48,"m":52,"n":56,"o":60,"p":64,"q":68,"r":72,"s":76,"t":80}}
      {"branch":{"tenant":"t05"},"fields":{"tenant":"t05","a":5,"b":10,"c":15,"d":20,"e":25,"f":30,"g":35,"h":40,"i":45,"j":50,"k":55,"l":60,"m":65,"n":70,"o":75,"p":80,"q":85,"r":90,"s":95,"t":100}}
      {"branch":{"tenant":"t06"},"fields":{"tenant":"t06","a":6,"b":12,"c":18,"d":24,"e":30,"f":36,"g":42,"h":48,"i":54,"j":60,"k":66,"l":72,"m":78,"n":84,"o":90,"p":96,"q":102,"r":108,"s":114,"t":120}}
      {"branch":{"tenant":"t07"},"fields":{"tenant":"t07","a":7,"b":14,"c":21,"d":28,"e":35,"f":42,"g":49,"h":56,"i":63,"j":70,"k":77,"l":84,"m":91,"n":98,"o":105,"p":112,"q":119,"r":126,"s":133,"t":140}}
      {"branch":{"tenant":"t08"},"fields":{"tenant":"t08","a":8,"b":16,"c":24,"d":32,"e":40,"f":48,"g":56,"h":64,"i":72,"j":80,"k":88,"l":96,"m":104,"n":112,"o":120,"p":128,"q":136,"r":144,"s":152,"t":160}}
      {"branch":{"tenant":"t09"},"fields":{"tenant":"t09","a":9,"b":18,"c":27,"d":36,"e":45,"f":54,"g":63,"h":72,"i":81,"j":90,"k":99,"l":108,"m":117,"n":126,"o":135,"p":144,"q":153,"r":162,"s":171,"t":180}}
      {"branch":{"tenant":"t10"},"fields":{"tenant":"t10","a":10,"b":20,"c":30,"d":40,"e":50,"f":60,"g":70,"h":80,"i":90,"j":100,"k":110,"l":120,"m":130,"n":140,"o":150,"p":160,"q":170,"r":180,"s":190,"t":200}}
      {"branch":{"tenant":"t11"},"fields":{"tenant":"t11","a":11,"b":22,"c":33,"d":44,"e":55,"f":66,"g":77,"h":88,"i":99,"j":110,"k":121,"l":132,"m":143,"n":154,"o":165,"p":176,"q":187,"r":198,"s":209,"t":220}}
      {"branch":{"tenant":"t12"},"fields":{"tenant":"t12","a":12,"b":24,"c":36,"d":48,"e":60,"f":72,"g":84,"h":96,"i":108,"j":120,"k":132,"l":144,"m":156,"n":168,"o":180,"p":192,"q":204,"r":216,"s":228,"t":240}}
      {"branch":{"tenant":"t13"},"fields":{"tenant":"t13","a":13,"b":26,"c":39,"d":52,"e":65,"f":78,"g":91,"h":104,"i":117,"j":130,"k":143,"l":156,"m":169,"n":182,"o":195,"p":208,"q":221,"r":234,"s":247,"t":260}}
      {"branch":{"tenant":"t14"},"fields":{"tenant":"t14","a":14,"b":28,"c":42,"d":56,"e":70,"f":84,"g":98,"h":112,"i":126,"j":140,"k":154,"l":168,"m":182,"n":196,"o":210,"p":224,"q":238,"r":252,"s":266,"t":280}}
      {"branch":{"tenant":"t15"},"fields":{"tenant":"t15","a":15,"b":30,"c":45,"d":60,"e":75,"f":90,"g":105,"h":120,"i":135,"j":150,"k":165,"l":180,"m":195,"n":210,"o":225,"p":240,"q":255,"r":270,"s":285,"t":300}}
      {"branch":{"tenant":"t16"},"fields":{"tenant":"t16","a":16,"b":32,"c":48,"d":64,"e":80,"f":96,"g":112,"h":128,"i":144,"j":160,"k":176,"l":192,"m":208,"n":224,"o":240,"p":256,"q":272,"r":288,"s":304,"t":320}}
      {"branch":{"tenant":"t17"},"fields":{"tenant":"t17","a":17,"b":34,"c":51,"d":68,"e":85,"f":102,"g":119,"h":136,"i":153,"j":170,"k":187,"l":204,"m":221,"n":238,"o":255,"p":272,"q":289,"r":306,"s":323,"t":340}}
      {"branch":{"tenant":"t18"},"fields":{"tenant":"t18","a":18,"b":36,"c":54,"d":72,"e":90,"f":108,"g":126,"h":144,"i":162,"j":180,"k":198,"l":216,"m":234,"n":252,"o":270,"p":288,"q":306,"r":324,"s":342,"t":360}}
      {"branch":{"tenant":"t19"},"fields":{"tenant":"t19","a":19,"b":38,"c":57,"d":76,"e":95,"f":114,"g":133,"h":152,"i":171,"j":190,"k":209,"l":228,"m":247,"n":266,"o":285,"p":304,"q":323,"r":342,"s":361,"t":380}}
      {"branch":{"tenant":"t20"},"fields":{"tenant":"t20","a":20,"b":40,"c":60,"d":80,"e":100,"f":120,"g":140,"h":160,"i":180,"j":200,"k":220,"l":240,"m":260,"n":280,"o":300,"p":320,"q":340,"r":360,"s":380,"t":400}}
      {"branch":{"tenant":"t21"},"fields":{"tenant":"t21","a":21,"b":42,"c":63,"d":84,"e":105,"f":126,"g":147,"h":168,"i":189,"j":210,"k":231,"l":252,"m":273,"n":294,"o":315,"p":336,"q":357,"r":378,"s":399,"t":420}}
      {"branch":{"tenant":"t22"},"fields":{"tenant":"t22","a":22,"b":44,"c":66,"d":88,"e":110,"f":132,"g":154,"h":176,"i":198,"j":220,"k":242,"l":264,"m":286,"n":308,"o":330,"p":352,"q":374,"r":396,"s":418,"t":440}}
      {"branch":{"tenant":"t23"},"fields":{"tenant":"t23","a":23,"b":46,"c":69,"d":92,"e":115,"f":138,"g":161,"h":184,"i":207,"j":230,"k":253,"l":276,"m":299,"n":322,"o":345,"p":368,"q":391,"r":414,"s":437,"t":460}}
      {"branch":{"tenant":"t24"},"fields":{"tenant":"t24","a":24,"b":48,"c":72,"d":96,"e":120,"f":144,"g":168,"h":192,"i":216,"j":240,"k":264,"l":288,"m":312,"n":336,"o":360,"p":384,"q":408,"r":432,"s":456,"t":480}}
      {"branch":{"tenant":"t25"},"fields":{"tenant":"t25","a":25,"b":50,"c":75,"d":100,"e":125,"f":150,"g":175,"h":200,"i":225,"j":250,"k":275,"l":300,"m":325,"n":350,"o":375,"p":400,"q":425,"r":450,"s":475,"t":500}}
      {"branch":{"tenant":"t26"},"fields":{"tenant":"t26","a":26,"b":52,"c":78,"d":104,"e":130,"f":156,"g":182,"h":208,"i":234,"j":260,"k":286,"l":312,"m":338,"n":364,"o":390,"p":416,"q":442,"r":468,"s":494,"t":520}}
      {"branch":{"tenant":"t27"},"fields":{"tenant":"t27","a":27,"b":54,"c":81,"d":108,"e":135,"f":162,"g":189,"h":216,"i":243,"j":270,"k":297,"l":324,"m":351,"n":378,"o":405,"p":432,"q":459,"r":486,"s":513,"t":540}}
      {"branch":{"tenant":"t28"},"fields":{"tenant":"t28","a":28,"b":56,"c":84,"d":112,"e":140,"f":168,"g":196,"h":224,"i":252,"j":280,"k":308,"l":336,"m":364,"n":392,"o":420,"p":448,"q":476,"r":504,"s":532,"t":560}}
      {"branch":{"tenant":"t29"},"fields":{"tenant":"t29","a":29,"b":58,"c":87,"d":116,"e":145,"f":174,"g":203,"h":232,"i":261,"j":290,"k":319,"l":348,"m":377,"n":406,"o":435,"p":464,"q":493,"r":522,"s":551,"t":580}}
      {"branch":{"tenant":"t30"},"fields":{"tenant":"t30","a":30,"b":60,"c":90,"d":120,"e":150,"f":180,"g":210,"h":240,"i":270,"j":300,"k":330,"l":360,"m":390,"n":420,"o":450,"p":480,"q":510,"r":540,"s":570,"t":600}}
      {"branch":{"tenant":"t31"},"fields":{"tenant":"t31","a":31,"b":62,"c":93,"d":124,"e":155,"f":186,"g":217,"h":248,"i":279,"j":310,"k":341,"l":372,"m":403,"n":434,"o":465,"p":496,"q":527,"r":558,"s":589,"t":620}}
      {"branch":{"tenant":"t32"},"fields":{"tenant":"t32","a":32,"b":64,"c":96,"d":128,"e":160,"f":192,"g":224,"h":256,"i":288,"j":320,"k":352,"l":384,"m":416,"n":448,"o":480,"p":512,"q":544,"r":576,"s":608,"t":640}}
      {"branch":{"tenant":"t33"},"fields":{"tenant":"t33","a":33,"b":66,"c":99,"d":132,"e":165,"f":198,"g":231,"h":264,"i":297,"j":330,"k":363,"l":396,"m":429,"n":462,"o":495,"p":528,"q":561,"r":594,"s":627,"t":660}}
      {"branch":{"tenant":"t34"},"fields":{"tenant":"t34","a":34,"b":68,"c":102,"d":136,"e":170,"f":204,"g":238,"h":272,"i":306,"j":340,"k":374,"l":408,"m":442,"n":476,"o":510,"p":544,"q":578,"r":612,"s":646,"t":680}}
      {"branch":{"tenant":"t35"},"fields":{"tenant":"t35","a":35,"b":70,"c":105,"d":140,"e":175,"f":210,"g":245,"h":280,"i":315,"j":350,"k":385,"l":420,"m":455,"n":490,"o":525,"p":560,"q":595,"r":630,"s":665,"t":700}}
      {"branch":{"tenant":"t36"},"fields":{"tenant":"t36","a":36,"b":72,"c":108,"d":144,"e":180,"f":216,"g":252,"h":288,"i":324,"j":360,"k":396,"l":432,"m":468,"n":504,"o":540,"p":576,"q":612,"r":648,"s":684,"t":720}}
      {"branch":{"tenant":"t37"},"fields":{"tenant":"t37","a":37,"b":74,"c":111,"d":148,"e":185,"f":222,"g":259,"h":296,"i":333,"j":370,"k":407,"l":444,"m":481,"n":518,"o":555,"p":592,"q":629,"r":666,"s":703,"t":740}}
      {"branch":{"tenant":"t38"},"fields":{"tenant":"t38","a":38,"b":76,"c":114,"d":152,"e":190,"f":228,"g":266,"h":304,"i":342,"j":380,"k":418,"l":456,"m":494,"n":532,"o":570,"p":608,"q":646,"r":684,"s":722,"t":760}}
      {"branch":{"tenant":"t39"},"fields":{"tenant":"t39","a":39,"b":78,"c":117,"d":156,"e":195,"f":234,"g":273,"h":312,"i":351,"j":390,"k":429,"l":468,"m":507,"n":546,"o":585,"p":624,"q":663,"r":702,"s":741,"t":780}}
      {"branch":{"tenant":"t40"},"fields":{"tenant":"t40","a":40,"b":80,"c":120,"d":160,"e":200,"f":240,"g":280,"h":320,"i":360,"j":400,"k":440,"l":480,"m":520,"n":560,"o":600,"p":640,"q":680,"r":720,"s":760,"t":800}}
      {"branch":{"tenant":"t41"},"fields":{"tenant":"t41","a":41,"b":82,"c":123,"d":164,"e":205,"f":246,"g":287,"h":328,"i":369,"j":410,"k":451,"l":492,"m":533,"n":574,"o":615,"p":656,"q":697,"r":738,"s":779,"t":820}}
      {"branch":{"tenant":"t42"},"fields":{"tenant":"t42","a":42,"b":84,"c":126,"d":168,"e":210,"f":252,"g":294,"h":336,"i":378,"j":420,"k":462,"l":504,"m":546,"n":588,"o":630,"p":672,"q":714,"r":756,"s":798,"t":840}}
      {"branch":{"tenant":"t43"},"fields":{"tenant":"t43","a":43,"b":86,"c":129,"d":172,"e":215,"f":258,"g":301,"h":344,"i":387,"j":430,"k":473,"l":516,"m":559,"n":602,"o":645,"p":688,"q":731,"r":774,"s":817,"t":860}}
      {"branch":{"tenant":"t44"},"fields":{"tenant":"t44","a":44,"b":88,"c":132,"d":176,"e":220,"f":264,"g":308,"h":352,"i":396,"j":440,"k":484,"l":528,"m":572,"n":616,"o":660,"p":704,"q":748,"r":792,"s":836,"t":880}}
      {"branch":{"tenant":"t45"},"fields":{"tenant":"t45","a":45,"b":90,"c":135,"d":180,"e":225,"f":270,"g":315,"h":360,"i":405,"j":450,"k":495,"l":540,"m":585,"n":630,"o":675,"p":720,"q":765,"r":810,"s":855,"t":900}}
      {"branch":{"tenant":"t46"},"fields":{"tenant":"t46","a":46,"b":92,"c":138,"d":184,"e":230,"f":276,"g":322,"h":368,"i":414,"j":460,"k":506,"l":552,"m":598,"n":644,"o":690,"p":736,"q":782,"r":828,"s":874,"t":920}}
      {"branch":{"tenant":"t47"},"fields":{"tenant":"t47","a":47,"b":94,"c":141,"d":188,"e":235,"f":282,"g":329,"h":376,"i":423,"j":470,"k":517,"l":564,"m":611,"n":658,"o":705,"p":752,"q":799,"r":846,"s":893,"t":940}}
      {"branch":{"tenant":"t48"},"fields":{"tenant":"t48","a":48,"b":96,"c":144,"d":192,"e":240,"f":288,"g":336,"h":384,"i":432,"j":480,"k":528,"l":576,"m":624,"n":672,"o":720,"p":768,"q":816,"r":864,"s":912,"t":960}}
      {"branch":{"tenant":"t49"},"fields":{"tenant":"t49","a":49,"b":98,"c":147,"d":196,"e":245,"f":294,"g":343,"h":392,"i":441,"j":490,"k":539,"l":588,"m":637,"n":686,"o":735,"p":784,"q":833,"r":882,"s":931,"t":980}}
      {"branch":{"tenant":"t50"},"fields":{"tenant":"t50","a":50,"b":100,"c":150,"d":200,"e":250,"f":300,"g":350,"h":400,"i":450,"j":500,"k":550,"l":600,"m":650,"n":700,"o":750,"p":800,"q":850,"r":900,"s":950,"t":1000}}
      {"branch":{"tenant":"t51"},"fields":{"tenant":"t51","a":51,"b":102,"c":153,"d":204,"e":255,"f":306,"g":357,"h":408,"i":459,"j":510,"k":561,"l":612,"m":663,"n":714,"o":765,"p":816,"q":867,"r":918,"s":969,"t":1020}}
      {"branch":{"tenant":"t52"},"fields":{"tenant":"t52","a":52,"b":104,"c":156,"d":208,"e":260,"f":312,"g":364,"h":416,"i":468,"j":520,"k":572,"l":624,"m":676,"n":728,"o":780,"p":832,"q":884,"r":936,"s":988,"t":1040}}
      {"branch":{"tenant":"t53"},"fields":{"tenant":"t53","a":53,"b":106,"c":159,"d":212,"e":265,"f":318,"g":371,"h":424,"i":477,"j":530,"k":583,"l":636,"m":689,"n":742,"o":795,"p":848,"q":901,"r":954,"s":1007,"t":1060}}
      {"branch":{"tenant":"t54"},"fields":{"tenant":"t54","a":54,"b":108,"c":162,"d":216,"e":270,"f":324,"g":378,"h":432,"i":486,"j":540,"k":594,"l":648,"m":702,"n":756,"o":810,"p":864,"q":918,"r":972,"s":1026,"t":1080}}
      {"branch":{"tenant":"t55"},"fields":{"tenant":"t55","a":55,"b":110,"c":165,"d":220,"e":275,"f":330,"g":385,"h":440,"i":495,"j":550,"k":605,"l":660,"m":715,"n":770,"o":825,"p":880,"q":935,"r":990,"s":1045,"t":1100}}
      {"branch":{"tenant":"t56"},"fields":{"tenant":"t56","a":56,"b":112,"c":168,"d":224,"e":280,"f":336,"g":392,"h":448,"i":504,"j":560,"k":616,"l":672,"m":728,"n":784,"o":840,"p":896,"q":952,"r":1008,"s":1064,"t":1120}}
      {"branch":{"tenant":"t57"},"fields":{"tenant":"t57","a":57,"b":114,"c":171,"d":228,"e":285,"f":342,"g":399,"h":456,"i":513,"j":570,"k":627,"l":684,"m":741,"n":798,"o":855,"p":912,"q":969,"r":1026,"s":1083,"t":1140}}
      {"branch":{"tenant":"t58"},"fields":{"tenant":"t58","a":58,"b":116,"c":174,"d":232,"e":290,"f":348,"g":406,"h":464,"i":522,"j":580,"k":638,"l":696,"m":754,"n":812,"o":870,"p":928,"q":986,"r":1044,"s":1102,"t":1160}}
      {"branch":{"tenant":"t59"},"fields":{"tenant":"t59","a":59,"b":118,"c":177,"d":236,"e":295,"f":354,"g":413,"h":472,"i":531,"j":590,"k":649,"l":708,"m":767,"n":826,"o":885,"p":944,"q":1003,"r":1062,"s":1121,"t":1180}}
      {"branch":{"tenant":"t60"},"fields":{"tenant":"t60","a":60,"b":120,"c":180,"d":240,"e":300,"f":360,"g":420,"h":480,"i":540,"j":600,"k":660,"l":720,"m":780,"n":840,"o":900,"p":960,"q":1020,"r":1080,"s":1140,"t":1200}}
      {"branch":{"tenant":"t61"},"fields":{"tenant":"t61","a":61,"b":122,"c":183,"d":244,"e":305,"f":366,"g":427,"h":488,"i":549,"j":610,"k":671,"l":732,"m":793,"n":854,"o":915,"p":976,"q":1037,"r":1098,"s":1159,"t":1220}}
      {"branch":{"tenant":"t62"},"fields":{"tenant":"t62","a":62,"b":124,"c":186,"d":248,"e":310,"f":372,"g":434,"h":496,"i":558,"j":620,"k":682,"l":744,"m":806,"n":868,"o":930,"p":992,"q":1054,"r":1116,"s":1178,"t":1240}}
      {"branch":{"tenant":"t63"},"fields":{"tenant":"t63","a":63,"b":126,"c":189,"d":252,"e":315,"f":378,"g":441,"h":504,"i":567,"j":630,"k":693,"l":756,"m":819,"n":882,"o":945,"p":1008,"q":1071,"r":1134,"s":1197,"t":1260}}
      {"branch":{"tenant":"t64"},"fields":{"tenant":"t64","a":64,"b":128,"c":192,"d":256,"e":320,"f":384,"g":448,"h":512,"i":576,"j":640,"k":704,"l":768,"m":832,"n":896,"o":960,"p":1024,"q":1088,"r":1152,"s":1216,"t":1280}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then the typed inspection refuses the read with "reply_too_large"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 64 complete rows
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT TEXT;
      """
    Then the last typed inspection has 64 returned rows and 64 complete rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @materialized_state_inspection
  Scenario Outline: Typed owner pages keep exact branch state and sensitivity, and a read goes on from its position
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING SENSITIVE, secret STRING SENSITIVE, seq I64, ingested_at_low_watermark I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, secret string, seq integer, ingested_at_low_watermark integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING SENSITIVE );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY plain SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY root_events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge typed-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT root_ingress ON edge PATH '/root';
      CREATE HTTP ENDPOINT INGESTOR root_ingestor FROM root_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO root_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION evidence TO events;
      START;
      """
    And http payload is posted to node "node-1" with host "typed-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha-private","secret":"alpha-first","seq":1,"ingested_at_low_watermark":7}
      """
    And http payload is posted to node "node-1" with host "typed-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta-private","secret":"beta-first","seq":2,"ingested_at_low_watermark":8}
      """
    And http payload is posted to node "node-1" with host "typed-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha-private","secret":"alpha-final","seq":3,"ingested_at_low_watermark":7}
      """
    And http payload is posted to node "node-1" with host "typed-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta-private","secret":"beta-final","seq":4,"ingested_at_low_watermark":8}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":3,"ingested_at_low_watermark":7}}
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":4,"ingested_at_low_watermark":8}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last state page reports private bytes and shared input
    And the last inspection JSON is the complete typed envelope
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":3,"ingested_at_low_watermark":7}}
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":4,"ingested_at_low_watermark":8}}
      """
    And the complete inspection row order is saved
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 2 complete rows
    And the typed inspection used its unit owner and a remote page when the cluster permits it
    And client "reader" describes relay "events" with the last inspection's exact counts
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE RELAY events;
      """
    Then the last command output contains
      """
      shared memory held by node:
      """
    And the last inspection page is the saved complete inspection's first row
    And the typed inspection preserves redaction and distinct watermark columns
    And the inspection continuation is saved with its complete counts and rows
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE branch.tenant = 'beta-private' LIMIT 1 FORMAT TEXT;
      """
    Then the last typed inspection has 1 returned rows and 1 complete rows
    And the last inspection TEXT uses its typed rows after the owner header
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":4,"ingested_at_low_watermark":8}}
      """
    When inspection client "reader" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 2 complete rows
    And the completed inspection has exactly 2 distinct rows with unchanged complete counts
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the inspection continuation is saved with its complete counts and rows
    When http payload is posted to node "node-1" with host "typed-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha-private","secret":"alpha-new-generation","seq":5,"ingested_at_low_watermark":9}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":5
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":5,"ingested_at_low_watermark":9}}
      """
    And the relay's materialized rows changed after the saved page
    # The continuation names the last branch it returned, so the read goes on with the next one
    # whatever happened to the rows it already returned.
    When inspection client "reader" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 2 complete rows
    And the last typed inspection carries no continuation
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":4,"ingested_at_low_watermark":8}}
      """
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY plain MATERIALIZED STATE record FORMAT JSON;
      """
    Then the typed inspection refuses the read with "not_materialized"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY absent MATERIALIZED STATE record FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_entity"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 18446744073709551615 FORMAT JSON;
      """
    Then the typed inspection refuses the read with "invalid_limit"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE branch.absent = 'value' FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_column"
    When http payload is posted to node "node-1" with host "typed-state-{{test_id}}.example.com" path "/root"
      """
      {"tenant":"root-private","secret":"root-secret","seq":99,"ingested_at_low_watermark":17}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "root_events" containing
      """
      {"branch":null,"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":99,"ingested_at_low_watermark":17}}
      """
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY root_events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 1 complete rows
    And the last inspection JSON is the complete typed envelope
    And the last typed inspection rows match
      """
      {"branch":null,"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":99,"ingested_at_low_watermark":17}}
      """
    And client "reader" describes relay "root_events" with the last inspection's exact counts
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    And client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And client "reader" describes relay "events" with the last inspection's exact counts
    And every node eventually reports held memory "state" between 0 and 0 bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @materialized_state_inspection
  Scenario Outline: A relay description gives exact counts for each partition and a typed refusal for an unassigned unit
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge partition-counts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "partition-counts-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "partition-counts-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":1}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","seq":2}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And client "reader" describes relay "events" with the last inspection's exact counts
    When these Plexus commands are executed on the leader node
      """
      STOP;
      BEGIN;
      CREATE RELAY unavailable SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE PLACEMENT unreachable FOR unavailable REQUIRE NODES WHERE tag('zone') = 'inspect-unavailable';
      COMMIT;
      """
    And client "reader" submits this Plexus command request
      """
      SHOW RELAY unavailable MATERIALIZED STATE record FORMAT JSON;
      """
    Then the typed inspection refuses the read with "owner_unavailable"
    When client "reader" executes these Plexus commands
      """
      DESCRIBE RELAY unavailable;
      """
    Then the last command output contains
      """
      branches: unavailable (owner_unavailable)
      rows: unavailable (owner_unavailable)
      state bytes: unavailable (owner_unavailable)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @materialized_state_inspection
  Scenario: A relay description gives exact counts when a partition owner goes offline
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      START;
      RELOCATE RELAY events PARTITION 0 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY events PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      STOP;
      """
    And these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RELAY events;
      """
    Then the last command output contains
      """
      partition 0: owner=node-1 replicas=-
      partition 1: owner=node-2 replicas=-
      """
    When node "node-2" is stopped
    Then within "90s" node "node-1" eventually reports status containing "raft member 'node-2' is not currently visible in gossip"
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RELAY events;
      """
    Then the last command output contains
      """
      partition 0: branches: 0
      partition 0: rows: 0
      partition 0: state bytes: 0
      partition 0: private state bytes: 0
      partition 0: shared memory held by node: 0
      partition 1: branches: unavailable (owner_unavailable)
      partition 1: rows: unavailable (owner_unavailable)
      partition 1: state bytes: unavailable (owner_unavailable)
      buffer metrics: unavailable
      """

  @materialized_state_inspection
  Scenario: A materialized page read from another node waits for bulk memory on the reading node
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge waiting-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "waiting-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    And http payload is posted to node "node-1" with host "waiting-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":2}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    # The reading node keeps room for the page's descriptor, which it reads under twice its few
    # hundred bytes and gives back, but not for its container: receiving and opening two small rows
    # takes about 5 KiB, the container's bytes beside the decoders' scratch and what the rows keep.
    When inspection client "reader" connects away from the last relay owner when possible
    And bulk memory on the reading node keeps only "3072" bytes free
    And client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the background Plexus execution is still running after "2s"
    When bulk memory on the reading node is released
    Then within "30s" the background Plexus execution reaches a successful outcome
    And the background read answered 2 rows of 2 from a remote owner

  @materialized_state_inspection
  Scenario Outline: A read during a partition count change waits for state-read memory while it holds no bulk memory
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The read waits for as long as the scenario holds the memory it needs, so its own deadline
    # ends none of the waits below.
    And node-1 starts with state-inspection-read-timeout = 10m
    And node-2 starts with state-inspection-read-timeout = 10m
    And node-3 starts with state-inspection-read-timeout = 10m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge moving-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "moving-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "moving-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":1}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","seq":2}}
      """
    # A stopped domain's partitions claim no key, so the change stays open, and every read keeps a
    # census of which partition holds each key. Its restarted owners have installed none of its rows,
    # so each opens the rows it stored, in state-read memory.
    When these Plexus commands are executed on the leader node
      """
      STOP;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And the cluster is restarted
    Then within "60s" a client of every node sees relay "events" hold 2 materialized rows
    # The scenario stands for an operation that holds the node's state-read memory and needs its
    # whole bulk memory to finish. The read waits for state-read memory meanwhile. It must hold no
    # bulk memory while it waits, or neither of the two could go on before the read's deadline.
    When inspection client "reader" connects to the owner of partition 1 of the last read
    And state-read memory on the reading node keeps only "1" bytes free
    And client "reader" begins executing these Plexus commands in the background
      """
      <read>
      """
    Then within "60s" a charge waits for state-read memory on the reading node
    And within "30s" the reading node grants its whole bulk memory
    And the background Plexus execution is still running after "100ms"
    When state-read memory on the reading node is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      <answer>
      """

    Examples:
      | cluster_size | read                                                             | answer                   |
      | 1            | SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT TEXT; | "branch.tenant":"beta"   |
      | 3            | SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT TEXT; | "branch.tenant":"beta"   |
      | 1            | DESCRIBE RELAY events;                                           | partition 1: branches: 1 |
      | 3            | DESCRIBE RELAY events;                                           | partition 1: branches: 1 |

  @materialized_state_inspection
  Scenario: A materialized page read from another node waits for the owner's bulk memory to hold its first row
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, value I64, message STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, message string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge first-row-relay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingest FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload for tenant "north" with value 1 and a 1048576 byte message is posted to host "first-row-relay-{{test_id}}.example.com" path "/events"
    And http payload for tenant "south" with value 2 and a 1048576 byte message is posted to host "first-row-relay-{{test_id}}.example.com" path "/events"
    Then within "30s" a client of every node sees relay "events" hold 2 materialized rows
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    # The owner keeps room for the page's descriptor, but not for encoding its first row, which
    # carries a 1 MiB message. The first row is what makes the read progress, so the owner waits
    # for room for it, holding nothing, rather than refusing the read.
    When inspection client "reader" connects away from the last relay owner when possible
    And bulk memory on the owner of the last read relay keeps only "524288" bytes free
    Then client "reader" describes relay "events" with the last inspection's exact counts
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 2 FORMAT JSON;
      """
    Then the background Plexus execution is still running after "2s"
    # Once the memory is released, the owner's page runs again within the share its first row
    # needed and carries that row. The reply then asks the owner for the next page, with the other.
    When bulk memory on every node is released
    Then within "30s" the background Plexus execution reaches a successful outcome
    And the background read answered 2 rows of 2 from a remote owner

  @materialized_state_inspection
  Scenario: A materialized relay read the owner's bulk memory cannot hold in one page pages through every row
    # A save of the records waits for more bulk memory than the scenario leaves free, and every read
    # behind it waits as well, so none is due while the scenario runs.
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, value I64, message STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, message string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge paged-relay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingest FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload for tenant "north" with value 1 and a 1048576 byte message is posted to host "paged-relay-{{test_id}}.example.com" path "/events"
    And http payload for tenant "south" with value 2 and a 1048576 byte message is posted to host "paged-relay-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with value 3 and a 1048576 byte message is posted to host "paged-relay-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with value 4 and a 1048576 byte message is posted to host "paged-relay-{{test_id}}.example.com" path "/events"
    And http payload for tenant "centre" with value 5 and a 1048576 byte message is posted to host "paged-relay-{{test_id}}.example.com" path "/events"
    And http payload for tenant "edge" with value 6 and a 1048576 byte message is posted to host "paged-relay-{{test_id}}.example.com" path "/events"
    Then within "30s" a client of every node sees relay "events" hold 6 materialized rows
    # Each record carries its 1 MiB message. A page for another node sets every row's bytes aside
    # twice, for the columns it gathers and for the body that carries them. With 5 MiB left on the
    # relay's owner a page ends after its second row, because the third no longer fits, and the read
    # goes on with the owner's next page until it has them all.
    When bulk memory on the owner of the last read relay keeps only "5242880" bytes free
    Then a client of every other node reads relay "events" materialized state at the default limit with every row once from more than one page of its owner
    When bulk memory on every node is released
    Then within "30s" every node reserves only the bulk memory the scenario holds
