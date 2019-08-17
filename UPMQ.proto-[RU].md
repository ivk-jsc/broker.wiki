#### Протокол клиент серверного обмена UPMQ.Proto

## Введение

**UPMQ.Proto** — это клиент серверный протокол, разработанный с использованием [google protobuf](https://developers.google.com/protocol-buffers/).
Используется диспетчером очередей **UPMQ** в качестве основного протокола. Является альтернативой таким протоколам как [AMQP](https://www.amqp.org/), [STOMP](https://stomp.github.io/), [OpenWire](http://activemq.apache.org/openwire-version-2-specification.html). Так как технологии google protobuf позволяют генерировать из **UPMQ.Proto** текст программы для многих языков программирования, то использование этого протокола сводится к правильной последовательности отправки запросов и получения ответов по сети.

Клиенты **UMQP.Proto** могут выступать в двух ролях :

* в качестве отправителя (`producer`). Роль позволяет отправлять сообщения с помощью фрейма [Message](#фрейм-message).
* в качестве получателя (`consumer`). Роль позволяет подписываться на заданную «тему» и получать фреймы типа [Message](#фрейм-message).

### *Философия дизайна*

**UPMQ.Proto** разрабатывался простым и расширяемым. Благодаря возможности быстро получить реализацию протокола в любимом языке программирования,разработка клиента или сервера становится проще, эффективная сериализация фреймов повышает скорость обмена данными.

### *Ключевые слова*

В описании протокола будут встречаться такие слова как `required` и `optional`. Они обозначают, что служебное поле фрейма требуется или является опциональным соответственно.

### *Особенности реализации*

Для обеспечения гарантированной совместимости серверов и клиентов рекомендуется в качестве транспортного протокола использовать `TCP`.

Данные следует отправлять в следующем виде:
```
[4байта — длина основного фрейма][8байт — длина фрейма с данными][Основной фрейм][Фрейм с данными]
```

Сокращенно
```
[header-len][body-len][header][body]
```

Если отправляется любой, кроме [Message](#фрейм-message), фрейм, то длина фрейма Body
отправляется нулевой, а сам фрейм [Body](#фрейм-body) совсем не отправляется.

## Фреймы протокола UPMQ.Proto

Протокол **UPMQ.Proto** состоит из фреймов. ***Фрейм*** — это формализованное сообщение, имеющее тип и содержащее повторяющиеся, обязательные и/или опциональные свойства (поля). Синтаксис фрейма соответствует спецификации google protobuf версии 2 для библиотек версии 3.0.0.

Фрейм имеет следующий общий вид:

```protobuf
message FrameTypeName {
        [requred|optional|repeated] property_type property_name = {1..N};
}
```

* `FrameTypeName` — имя фрейма, одновременно является его типом.
* `required` | `oprinal` | `repeated` — обязательное, повторяющееся или
    опциональное поле
* `property_type` — тип поля. Может принимать значения в соответствии
    со спецификацией google protobuf, например, `string`, `int32`, `map`.
* `property_name` — имя поля

Всей строке должен быть присвоен порядковый номер внутри фрейма, начиная с единицы.

Например, фрейм для создания объекта соединения выглядит так

```protobuf
message Connect {

 required string           client_id = 1;

 optional string           username = 2;

 optional string           password = 3;

 optional Heartbeat        heartbeat = 4;

 optional ClientVersion    client_version = 5;

 optional ProtocolVersion  protocol_version = 6;

 optional int32            max_not_acknowledged_messages = 8 [default = 1];

}
```

### Кодировка данных

Требования к кодировке предъявляются лишь к строкам. Все строки
должны быть в кодировке `UTF-8`.

### Данные

Данные передаются с помощью фреймов [Message](#фрейм-message) и [Body](#фрейм-body). Фрейм [Message](#фрейм-message) всегда передается вместе с фреймом [Body](#фрейм-body), т.е. за фреймом [Message](#фрейм-message) всегда должен приходить фрейм [Body](#фрейм-body).

Остальные фреймы являются информационными. Один фрейм может содержать в себе другой, в соответствии с протоколом.

На фреймы, у которых есть поле `receipt_id`, можно запросить квитанцию об обработке (фрейм [Receipt](#фрейм-receipt)), заполнив это поле уникальным
идентификатором.

В случае ошибки, сервер отправляет фрейм [Error](#фрейм-error), с описанием
проблемы.

#### Фрейм ProtoMessage - основной фрейм

```protobuf
message ProtoMessage {

    oneof ProtoMessageType {

        Connect connect = 1;

        Connected connected = 2;

        Disconnect disconnect = 3;

        ClientInfo client_info = 4;

        Session session = 5;

        Unsession unsession = 6;

        Subscription subscription = 7;

        Subscribe subscribe = 8;

        Unsubscribe unsubscribe = 9;

        Unsubscription unsubscription = 10;

        Begin begin = 11;

        Commit commit = 12;

        Abort abort = 13;

        Ack ack = 14;

        Message message = 15;

        Receipt receipt = 16;

        Error error = 17;

        Browser browser = 18;

        BrowserInfo browser_info = 19;

        Sender sender = 20;

        Unsender unsender = 21;

        Ping ping = 22;

        Pong pong = 23;

        Destination destination = 24;

        Undestination undestination = 25;

    }

    required string object_id = 100;

    required int32 request_reply_id = 101;

}
```

Общий фрейм, является базовым для всех остальных. Т.е. получив такой фрейм можно узнать какого типа основной фрейм и получить его.
Базовый фрейм может содержать один из основных фреймов :

* [Connect](#фрейм-connect),
* [Connected](#фрейм-connected),
* [ClientInfo](#фрейм-clientinfo),
* [Session](#фрейм-session),
* [Unsession](#фрейм-unsession),
* [Destination](#фрейм-destination),
* [Undestination](#фрейм-undestination),
* [Browser](#фрейм-browser),
* [Subscription](#фрейм-subscribe),
* [Unsubscription](#фрейм-unsubscribe),
* [Subscribe](#фрейм-subscribe),
* [Unsubscribe](#фрейм-unsubscribe),
* [Begin](#фрейм-begin),
* [Commit](#фрейм-commit),
* [Abort](#фрейм-abort),
* [Ack](#фрейм-ack),
* [Sender](#фрейм-sender),
* [Unsender](#фрейм-unsender),
* [Disconnect](#фрейм-disconnect),
* [Ping](#фрейм-ping),
* [BrowserInfo](#фрейм-browserinfo),
* [Receipt](#фрейм-receipt),
* [Error](#фрейм-error),
* [Pong](#фрейм-pong),
* [Message](#фрейм-message).

Если базовый фрейм не содержит ни одного основного, то это ошибка.

Все фреймы делятся на «клиентские», «серверные» и «общие». "Серверные фреймы" — это фреймы предназначенные для сервера, "клиентские фреймы" — предназначены для клиента.
К «серверным» относятся :

* [Connect](#фрейм-connect),
* [ClientInfo](#фрейм-clientinfo),
* [Session](#фрейм-session),
* [Unsession](#фрейм-unsession),
* [Destination](#фрейм-destination),
* [Undestination](#фрейм-undestination),
* [Browser](#фрейм-browser),
* [Subscription](#фрейм-subscribe),
* [Unsubscription](#фрейм-unsubscribe),
* [Subscribe](#фрейм-subscribe),
* [Unsubscribe](#фрейм-unsubscribe),
* [Begin](#фрейм-begin),
* [Commit](#фрейм-commit),
* [Abort](#фрейм-abort),
* [Ack](#фрейм-ack),
* [Sender](#фрейм-sender),
* [Unsender](#фрейм-unsender),
* [Disconnect](#фрейм-disconnect),
* [Ping](#фрейм-ping)

К «клиентским» относятся :

* [Connected](#фрейм-connected),
* [BrowserInfo](#фрейм-browserinfo),
* [Receipt](#фрейм-receipt),
* [Error](#фрейм-error),
* [Pong](#фрейм-pong).

Общим фреймом является [Message](#фрейм-message).

Параметр `object_id` должен содержать идентификатор клиентского объекта, от имени которого отправляется фрейм.
Этот же идентификатор клиент получит в ответном фрейме. Параметр `request_reply_id` — номер синхронного запроса, генерируется клиентом и используется для связывания синхронного запроса с соответствующим ответом.

#### Фрейм Connect

```protobuf
message Connect {

 required string           client_id = 1;

 optional string           username = 2;

 optional string           password = 3;

 optional Heartbeat        heartbeat = 4;

 optional ClientVersion    client_version = 5;

 optional ProtocolVersion  protocol_version = 6;

 optional int32            max_not_acknowledged_messages = 8 [default = 1];

}
```

Отправляется клиентом сразу после установки соединения.

`client_id` — идентификатор сетевого клиента (соединения), задается
пользователем, должен быть уникальным для заданного сервера. В качестве
значения рекомендуется использовать `GUID`.

`username` и  `password` — логин и пароль пользователя, пока не используется.

`heartbeat` — настройка времени контроля сетевого взаимодействия.
Определяется фреймом [Heartbeat](#фрейм-heartbeat).

`client_version` — параметры версии клиентской библиотеки.
Определяется фреймом [ClientVersion](#фрейм-clientversion).

`protocol_version` — параметры версии протокола.
Определяется фреймом [ProtocolVersion](#фрейм-protocolversion).

`max_not_acknowledged_messages` — максимальное количество сообщений, которое сервер может отправить клиенту без квитирования.

В случае успеха сервер должен присылать в ответ фрейм [Connected](#фрейм-connected), иначе фрейм [Error](#фрейм-error).

#### Фрейм HeartBeat

```protobuf
message Heartbeat{

        required int32 send_timeout = 1;

        required int32 recv_timeout = 2;

}
```

`send_timeout` — указывает с каким минимальным периодом отправитель гарантирует отправлять уведомления о состоянии.

`recv_timeout` — указывает на то, как часто готов получать уведомления от абонента.

Параметры задаются в миллисекундах.

#### Фрейм ClientVersion

```protobuf
message ClientVersion {

 optional string vendor_id = 1;

 optional int32 client_major_version = 2 [default = 1];

 optional int32 client_minor_version = 3 [default = 2];

 optional int32 client_revision_version = 4;

}
```

`vendor_id` — наименование разработчика,

`client_major_version` — старшее число в наименовании версии клиента,

`client_minor_version` — младшее число в наименовании версии клиента,

`client_revision_version` — версия ревизии или сборки  клиента.

Параметры по-умолчанию задаются с помощью параметра `default`.

#### Фрейм Connected

```protobuf
message Connected {

 optional ServerVersion server = 1;

 optional ProtocolVersion protocol = 2;

 optional Heartbeat heartbeat = 3;

}
```

Отправляется сервером в ответ на фрейм [Connect](#фрейм-connect).

`server_version` — параметры версии сервера.
Определяется фреймом [ServerVersion](#фрейм-serverversion),

`protocol_version` — параметры версии протокола.
Определяется фреймом [ProtocolVersion](#фрейм-protocolversion)`ProtocolVersion`,

`heartbeat` — настройка времени контроля сетевого взаимодействия,
определяется фреймом [Heartbeat](#фрейм-heartbeat).

#### Фрейм ProtocolVersion

```protobuf
message ProtocolVersion {

    optional int32 protocol_major_version = 1;

    optional int32 protocol_minor_version = 2;

}
```

`protocol_major_version` — старшее число версии протокола
`protocol_minor_version` — младшее число версии протокола

#### Фрейм ServerVersion

```protobuf
message ServerVersion {

 optional string vendor_id = 1 [default = "upmq"];

 optional int32 server_major_version = 2 [default = 3];

 optional int32 server_minor_version = 3 [default = 4];

 optional int32 server_revision_version = 4;

}
```

`vendor_id` — наименование разработчика и/или сервера,

`server_major_version` — старшее число в наименовании версии сервера,

`server_minor_version` — младшее число в наименовании версии сервера,

`server_revision_version` — версия ревизии или сборки  сервера.

Параметры по-умолчанию задаются с помощью параметра `default`.

#### Фрейм ClientInfo

```protobuf
message ClientInfo {

 required string old_client_id = 1;

 required string new_client_id = 2;

 optional string receipt_id = 3;

}
```

Отправляется серверу для изменения значения `client_id` с текущего на указанный.

`old_client_id` — текущий идентификатор клиента (соединения).

`new_client_id` — новый идентификатор клиента (соединения).

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

#### Фрейм Disconnect

```protobuf
message Disconnect {

    required string client_id = 1;

    optional string receipt_id = 2;

}
```

Отправляется серверу для уведомления о завершении соединения

`client_id` — идентификатор сетевого клиента (соединения),

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

#### Фрейм Session

```protobuf
message Session {

    required string session_id = 1;

    required Acknowledge acknowledge_type = 2 [default = AUTO_ACKNOWLEDGE];

    optional string receipt_id = 3;

    required string connection_id = 4;

}
```

Фрейм необходим для заведения рабочей сессии на стороне сервера, в рамках которой будут производится действия с очередями сообщений, например транзакционная запись или чтение. В рамках одной сессии может производится обмен с разными очередями и в разных режимах.

`session_id` — уникальный идентификатор, генерируется клиентом, используется для маркировки всех сообщений, которые будут отправлены или получены в рамках этой сессии, рекомендуется использовать `GUID`.

`acknowledge_type` — тип квитирования получаемых от сервера сообщений.
Используется при оформлении подписки на очередь.
Определяется перечислением [Acknowledge](#фрейм-acknowledge).

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

`connection_id` — идентификатор клиента (соединения), равен `client_id`

##### Перечисление Acknowledge

```protobuf
enum Acknowledge {

 SESSION_TRANSACTED = 0;

 AUTO_ACKNOWLEDGE = 1;

 CLIENT_ACKNOWLEDGE = 2;

 DUPS_OK_ACKNOWLEDGE = 3;

}
```

`SESSION_TRANSACTED` — чтение должно происходить в режиме транзакции, подтверждением получения всех сообщений является отправка фрейма [Commit](#фрейм-commit).

`AUTO_ACKNOWLAGE` — чтение должно происходить с автоматической отправкой подтверждения о получении фреймом [Ack](#фрейм-ack).

`CLIENT_ACNOWLAGE` — чтение происходит в схожем с `SESSION_TRANSACTED` режимом, только фактом подтверждения получения всех сообщений должна быть отправка фрейма [Ack](#фрейм-ack) с указанием идентификатора сессии (`session_id`), в рамках которой были получены все сообщения.

`DUPS_OK_ACKNOWLEDGE` — вариант необходим для совместимости с `JMS`, режим схож с `AUTO_ACKNOWLAGE`, только работа по подтверждению получения сообщения перекладывается на [Session](#фрейм-session). Сообщения будут вновь доставлены в случае возникновения ошибки.

#### Фрейм Unsession

```protobuf
message Unsession {

    required string session_id = 1;

    optional string receipt_id = 2;

}
```

Фрейм используется для закрытия(завершения) сессии. После обработки этого фрейма, сервер «откатит» все незавершенные транзакции.

`session_id` — уникальный идентификатор, который был использован при отправке фрейма [Session](#фрейм-session).

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

#### Фрейм Destination

```protobuf
message Destination {

    required string destination_uri = 1;

    optional string receipt_id = 2;

}
```

Фрейм отправляется на сервер для создания "временной" очереди или "временной темы", при завершении создателя очереди/темы — очередь/тема уничтожается.

`destination_uri` — направление сообщения. Задается клиентом в виде `uri`: `тип://имя`, где «тип» — это тип направления, может принимать значения `temp-queue` и `temp-topic`

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

#### Фрейм Undestination

```protobuf
message Undestination {

    required string destination_uri = 1;

    optional string receipt_id = 2;

}
```

Фрейм отправляется на сервер для уничтожения "временной" очереди или "временной темы".

`destination_uri` — направление сообщения. Задается клиентом в виде `uri`: `тип://имя`, где «тип» — это тип направления, может принимать значения `temp-queue` и `temp-topic`

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

### Фрейм Sender

```protobuf
message Sender {

    required string sender_id = 1;

    required string destination_uri = 2;

    required string session_id = 3;

    optional string receipt_id = 4;

}
```

Фрейм отправляется для создания контекста отправителя на сервере.

`sender_id` — идентификатор отправителя, задается клиентом, должен быть уникальным в рамках сессии, рекомендуется использовать `GUID`,

`destination_uri` — направление сообщения. Задается клиентом в виде `uri`: `тип://имя`. Для создания неспецифицированного отправителя, `destination_uri` должен быть пустым,

`session_id` — идентификатор сессии,

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

### Фрейм Unsender

```protobuf
message Unsender {

    required string sender_id = 1;

    required string destination_uri = 2;

    required string session_id = 3;

    optional string receipt_id = 4;

}
```

Фрейм отправляется для уведомленя о завершении процесса отправки сообщений.

`sender_id` — идентификатор отправителя, задается клиентом, должен быть уникальным в рамках сессии, рекомендуется использовать `GUID`,

`destination_uri` — направление сообщения. Задается клиентом в виде `uri`: `тип://имя`. Для удаления неспецифицированного отправителя, `destination_uri` должен быть пустым,

`session_id` — идентификатор сессии,

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

#### Фрейм Message

```protobuf
message Message {

    required string message_id = 1;

    required string destination_uri = 2;

    required int32  priority = 3;

    required bool   persistent = 4;

    optional string correlation_id = 5;

    optional string reply_to = 6;

    optional string type = 7;

    required int64  timestamp = 8;

    optional int64  timetolive = 9;

    optional int64  expiration = 10;

    optional bool   redelivered = 11;

    map<string, Property> property = 12;

    required int32  body_type = 13 [default = 0];

    required string session_id = 14;

    optional int32  delivery_count = 15 [default = 1];

    optional string group_id = 16;

    optional int32  group_seq = 17;

    required string sender_id = 18;

    optional string receipt_id = 19;

}
```

Фрейм необходим для описания свойств сообщения, используется вместе с фреймом [Body](#фрейм-body) для отправки сообщений от клиента к серверу и обратно.
На каждое принятое сообщение сервер отправляет в ответ фрейм [Receipt](#фрейм-receipt), где `receipt_id` соответствует `message_id`. В случае ошибки — фрейм [Error](#фрейм-error).

`message_id` — идентификатор сообщения, задается клиентом. Должен быть уникальным, рекомендуется использовать `GUID`.

`destination_uri` — направление сообщения. Задается клиентом в виде `uri`: `тип://имя`, где «тип» — это тип направления, может принимать значения

* `queue` — «очередь», предполагает для каждого сообщения имеется только один получатель,
* `topic` — «тема», предполагается, что сообщение будет доставлено всем подписчикам,
* `temp_queue` — «временная очередь», то же, что и «очередь», только существует в рамках одного соединения. При закрытии соединения, «временная очередь» уничтожается,
* `temp_topic` — «временная тема», то же, что и «тема», только существует в рамках одного соединения. При закрытии соединения, «временная тема» уничтожается.

Например, `queue://TEST_QUEUE` или `topic://NEWS/WEATHER`.

`priority` — приоритет, задается клиентом. Это число от 1 до 10, чем больше число, тем ниже приоритет. Приоритет влияет на очередность получения сообщения,

`persistent` — признак персистентности, задается клиентом, указывает на способ хранения сообщения на сервере, `true` — долговременное хранение, `false` — хранение в оперативной памяти,

`correlation_id` — идентификатор прикладного квитирования, может быть использован программистом по своему усмотрению,

`reply_to` — имя направления для отправки уведомления. Может быть использовано программистом для решения прикладных вопросов по дополнительной маршрутизации,

`type` — тип прикладного сообщения, может быть использовано программистом по его усмотрению,

`timestamp` — время создания сообщения, задается как unix-время.

`timetolive` — время жизни сообщения, отсчитывается с момента попадания на сервер, указывается в миллисекундах,

`expiration` — время когда сообщение считается неактуальным, задается как unix-время,

`redelivered` — признак повторной отправки сообщения, указывается клиентом, при необходимости,

`property` — множество дополнительных свойств сообщения, задается в виде «`ключ`»:«`значение`», где `ключ` — это произвольная строка, а `значение` —  один
из вариантов, описанный в фрейме [Property](#фрейм-property)``,

`body_type` — тип данных для фрейма [Body](#фрейм-body), указывается клиентом используется сервером в случаях, когда необходимо сообщение перенаправить и не распаковывать,

`session_id` — идентификатор сессии, в рамках которой отправляется сообщение.

`delivery_count` — количество доставок сообщения, увеличивается в случаях повторной доставки сообщения, например после фрейма [Abort](#фрейм-abort), при повторной отправке сообщения,

`group_id` — идентификатор группы сообщений, задается клиентом,

`group_seq` — порядковый номер сообщения в конкретной группе (`group_id`).
Заполняется сервером при отправке сообщения подписчику.

`sender_id` — идентификатор отправителя, задается при отправке фрейма [Sender](#фрейм-sender),

`receipt_id` — идентификатор для квитирования. Если указан, то , в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error)

#### Фрейм Property

```protobuf
message Property {

 oneof PropertyValue {

  string value_string = 1;

  int32  value_char = 2;

  bool   value_bool = 3;

  int32  value_byte = 4;

  int32  value_short = 5;

  int32  value_int = 6;

  int64  value_long = 7;

  float  value_float = 8;

  double value_double = 9;

  bytes  value_bytes = 10;

  string value_object = 11;

 }

 required bool is_null = 12;

}
```

Фрейм используется для задания значения дополнительного свойства сообщения.

`value_string` — строка, т.е. последовательность отображаемых символов, заканчивающаяся шестнадцатеричным нулем,

`value_char` — любой отображаемый символ,

`value_bool` — булево значение, true или false,

`value_byte` — целое число от -128 до 127,

`value_short` — целое число от -32768 до 32767,

`value_int` — целое число от -2147483648 до 2147483647,

`value_long` — целое число от -9223372036854775808 до 9223372036854775807,

`value_float` — дробное число от 3.4е-038 до 3.4е+038,

`value_double` — дробное число от 1.7е-308 до 1.7е+308,

`value_bytes` — последовательность байт,

`value_object` — сериализованный объект языка программирования.

`is_null` — указывает на то, что свойство пустое или нет.

#### Фрейм Body — фрейм с данными

```protobuf
message Body {

 oneof BodyType {

  TextBody text_body = 1;

  MapBody map_body = 2;

  ObjectBody object_body = 3;

  BytesBody bytes_body = 4;

  StreamBody stream_body = 5;

 }

 message TextBody {

  optional string value = 1;

 }

 message MapBody {

  map<string, Property> value = 1;

 }

 message ObjectBody {

  optional string value = 1;

 }

 message BytesBody {

  optional bytes value = 1;

 }

 message StreamBody {

  optional bytes value = 1;

 }

}
```

Фрейм используется для передачи тела данных сообщения. Отправляется
сразу за фреймом [Message](#фрейм-message). Фрейм [Body](#фрейм-body) может содержать в себе один из
типов тела [BodyType](#фрейм-body):

* `TextBody` — текстовый тип, указывает на то что, в поле value содержится текст,
* `MapBody` — тип коллекция,  указывает на то что, в поле value содержится множество пар типа «ключ»:«значение»,
* `ObjectBody` — тип объект,  указывает на то что, в поле value содержится сериализованный объект языка программирования. Необходимо помнить, что сериализованные объекты можно передавать только при условии, что и отправитель и получатель используют одну среду исполнения или язык программирования.
* `BytesBody` — тип байтовая последовательность,  указывает на то что, в поле value содержится массив байт,
* `StreamBody` — тип байтовый поток,  указывает на то что, в поле value содержится массив байт.

#### Фрейм Subscription

```protobuf
message Subscription {

    required string destination_uri = 1;

    required string session_id = 2;

    optional string subscription_name = 3;

    optional string receipt_id = 4;

    optional string selector = 5;

    optional bool   durable = 6;

    optional bool   browse = 7;

    optional bool   no_local = 8;

}
```

Отправка этого фрейма позволяет оформить подписку на получение от сервера
сообщений с указанного направления.

`destination_uri` — имя направления в формате `тип://тема` или `тип://очередь`,

`session_id` — идентификатор сессии

`subscription_name` — идентификатор подписки, задается клиентом, для возможности при повторном подключении продолжить работу,

`receipt_id` — идентификатор для квитирования. Если указан, то, в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

`selector` — строка, определяющая дополнительные параметры выборки сообщений по их свойствам в стандарте SQL92,

`durable` — признак, определяющий является ли подписка постоянной или будет удалена по завершению соединения.

`browse` — признак, определяющий вариант подписки в режиме просмотра очереди, т.е. все сообщения в этой очереди будут дублироваться в адрес этой подписки и не будут влиять на работу основного подписчика.

`no_local` — признак, определяющий необходимость получать "свои" сообщения. Если `no_local` равен true, то если в рамках одного соединения существуют публикатор и подписчик одной темы, то все сообщения отправленные публикатором будут получены подписчиком, если `no_local` равен false, то сообщения получат только те подписчики, которые были созданы в рамках других соединений.

#### Фрейм Unsubscription

```protobuf
message Unsubscription {

    required string destination_uri = 1;

    required string session_id = 2;

    optional string subscription_name = 3;

    optional string receipt_id = 4;

    optional bool   durable = 5;

    optional bool   browse = 6;

}
```

Фрейм отправляется для удаления заранее оформленной подписки.

`destination_uri` — имя направления в формате `тип://тема` или `тип://очередь`,

`session_id` — идентификатор сессии

`subscription_name` — идентификатор подписки, задается клиентом, для возможности при повторном подключении продолжить работу,

`receipt_id` — идентификатор для квитирования. Если указан, то, в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

`durable` — признак, определяющий является ли подписка постоянной или будет удалена по завершению соединения.

`browse` — признак, определяющий вариант подписки в режиме просмотра очереди, т.е. все сообщения в этой очереди будут дублироваться в адрес этой подписки и не будут влиять на работу основного подписчика.

#### Фрейм Subscribe

```protobuf
message Subscribe {

    required string destination_uri = 1;

    required string subscription_name = 2;

    required string session_id = 3;

    optional bool   browse = 4;

    optional string receipt_id = 5;

}
```

Отправка этого фрейма позволяет активировать подписку на получение от сервера
сообщений с указанного направления.

`destination_uri` — имя направления в формате `тип://тема` или `тип://очередь`,

`subscription_name` — идентификатор подписки, задается клиентом, для возможности при повторном подключении продолжить работу,

`session_id` — идентификатор сессии,

`browse` — признак, определяющий вариант подписки в режиме просмотра очереди, т.е. все сообщения в этой очереди будут дублироваться в адрес этой подписки и не будут влиять на работу основного подписчика,

`receipt_id` — идентификатор для квитирования. Если указан, то, в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

#### Фрейм Unsubscribe

```protobuf
message Unsubscribe {

    required string destination_uri = 1;

    required string subscription_name = 2;

    required string session_id = 3;

    optional string receipt_id = 4;

    optional bool   durable = 5;

    optional bool   browse = 6;

}
```

Фрейм отправляется для приостановки заранее оформленной подписки.

`destination_uri` — имя направления в формате `тип://тема` или `тип://очередь`,

`session_id` — идентификатор сессии

`subscription_name` — идентификатор подписки, задается клиентом, для возможности при повторном подключении продолжить работу,

`receipt_id` — идентификатор для квитирования. Если указан, то, в случае успеха сервер вернет фрейм [Receipt](#фрейм-receipt), иначе, фрейм [Error](#фрейм-error).

`durable` — признак, определяющий является ли подписка постоянной или будет удалена по завершению соединения.

`browse` — признак, определяющий вариант подписки в режиме просмотра очереди, т.е. все сообщения в этой очереди будут дублироваться в адрес этой подписки и не будут влиять на работу основного подписчика.

#### Фрейм Browser

```protobuf
message Browser {

    required string destination_uri = 1;

    optional string subscription_name = 2;

}
```

Если подписка была оформлена в режиме `browser`, то отправка данного фрейма позволяет запросить количество сообщений в очереди и создать "снимок" текущего состояния очереди для последующего вычитывания. В случае успеха сервер вернет фрейм [BrowserInfo](#фрейм-browserinfo), иначе [Error](#фрейм-error).

`destination_uri` — имя направления в формате `тип://очередь`,

`subscription_name` — идентификатор подписки, задается клиентом, для возможности при повторном подключении продолжить работу.

#### Фрейм BrowserInfo

```protobuf
message BrowserInfo {

    required int64 message_count = 1;

}
```

Фрейм отправляется клиенту в ответ на запрос фреймом [Browser](#фрейм-browser).

`message_count` — количество сообщений в текущем "снимке" очереди.

#### Фрейм Begin

```protobuf
message Begin {

 required string session_id = 1;

 optional string receipt_id = 2;

}
```

Фрейм отправляется клиентом для задания транзакционного режима в рамках
указанной сессии.

`session_id` — идентификатор сессии, заданный ранее фреймом [Session](#фрейм-session),

`receipt_id` — идентификатор для квитирования.

#### Фрейм Commit

```protobuf
message Commit {

 required string sesion_id = 1;

 optional string receipt_id = 2;

}
```

Фрейм отправляется клиентом для фиксации всех действий, произведенных в рамках транзакции.

`session_id` — идентификатор сессии,

`receipt_id` — идентификатор для квитирования.

#### Фрейм Abort

```protobuf
message Abort {

 required string session_id = 1;

 optional string receipt_id = 2;

}
```

Фрейм используется для отката всех изменений, произведенных в транзакции.

`session_id` — идентификатор сессии,

`receipt_id` — идентификатор для квитирования.

#### Фрейм Ack

```protobuf
message Ack {

    required string destination_uri = 1;

    required string message_id = 2;

    required string subscription_name = 3;

    optional string session_id = 4;

    optional string receipt_id = 5;

}
```

Фрейм отправляется клиентом на сервер для подтверждения получения сообщения или сообщений.

`destination_uri` — имя направления в формате `тип://тема` или `тип://очередь`,

`message_id` — идентификатор сообщения, которое подтверждается, заполняется всегда, если используется режим клиентского подтверждения, то будут подтверждены это сообщения и все, полученные ранее.

`subscription_name` — идентификатор подписки, задается клиентом, для возможности при повторном подключении продолжить работу,

`session_id` — идентификатор сессии,

`receipt_id` — идентификатор для квитирования.

#### Фрейм Ping

```protobuf
message Ping {
}
```

Фрейм отправляется серверу для гарантии удержания соединения при бездействии.

#### Фрейм Pong

```protobuf
message Pong {
}
```

Фрейм отправляется клиенту в ответ на фрейм [Ping](#фрейм-ping) для гарантии удержания соединения при бездействии.

#### Фрейм Receipt

```protobuf
message Receipt {

 required string receipt_id = 1;

}
```

Фрейм квитирования отправляется сервером в адрес клиента в случае успеха.

`receipt_id` — идентификатор для квитирования,

#### Фрейм Error

```protobuf
message Error {

 required string receipt_id = 1;

 required ErrorCode error_code = 2;

 optional string error_message = 3;

}
```

Фрейм описания ошибки отправляется сервером в адрес клиента, в случае, когда произошел сбой обработки какого-либо клиентского фрейма.

`receipt_id` — идентификатор квитирования,

`error_code` — код ошибки из перечисления ErrorCode,

`error_message` — расшифровка ошибки, т.е. описание проблемы.

##### Перечисление ErrorCode

```protobuf
enum ErrorCode {
  NOT_ERROR = 0;
  ERROR_UNKNOWN = 1;
  ERROR_ON_SAVE_MESSAGE = 2;
  ERROR_ON_GET_MESSAGE = 3;
  ERROR_ON_ACK_MESSAGE = 4;
  ERROR_CLIENT_ID_EXISTS = 5;
  ERROR_ON_SUBSCRIPTION = 6;
  ERROR_ON_SUBSCRIBE = 7;
  ERROR_ON_UNSUBSCRIBE = 8;
  ERROR_ON_UNSUBSCRIPTION = 9;
  ERROR_ON_BEGIN = 10;
  ERROR_ON_COMMIT = 11;
  ERROR_ON_ABORT = 12;
  ERROR_CONNECTION = 13;
  ERROR_ON_SESSION = 14;
  ERROR_ON_UNSESSION = 15;
  ERROR_DESTINATION = 16;
  ERROR_STORAGE = 17;
  ERROR_INVALID_SELECTOR = 18;
  ERROR_ON_BROWSER = 19;
  ERROR_ON_SENDER = 20;
  ERROR_ON_UNSENDER = 21;
  ERROR_ON_DESTINATION = 22;
  ERROR_ON_UNDESTINATION = 23;
}
```