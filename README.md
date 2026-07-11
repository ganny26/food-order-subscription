
# Restaurant Food Order App - Microservice

A Spring Boot microservice built with DGS GraphQL, Kotlin, MongoDB, and Kafka for managing restaurant food orders with real-time subscription support.

## Architecture

```
┌─────────────────────────────────────────┐
│     GraphQL Client (UI/Mobile)          │
└────────────────┬────────────────────────┘
                 │
         ┌───────▼────────┐
         │  DGS GraphQL   │
         │  (Queries,     │
         │   Mutations,   │
         │   Subscriptions)
         └───────┬────────┘
                 │
     ┌───────────┼───────────┐
     │           │           │
┌────▼───┐  ┌────▼────┐  ┌──▼──────┐
│ MongoDB │  │  Kafka  │  │ Event   │
│  (Food, │  │ (Order  │  │Publisher│
│  Order) │  │ Events) │  │ (WebSocket)
└─────────┘  └─────────┘  └─────────┘
```

## Tech Stack

- **Framework**: Spring Boot 3.2.0
- **Language**: Kotlin 1.9.20
- **GraphQL**: Netflix DGS 8.0.1
- **Database**: MongoDB 7.0
- **Message Queue**: Apache Kafka 7.5.0
- **Containerization**: Docker
- **Orchestration**: Kubernetes
- **Build Tool**: Gradle 8.4

## Project Structure

```
src/main/
├── kotlin/com/restaurant/
│   ├── RestaurantApplication.kt           # Spring Boot entry point
│   ├── model/                              # Domain models
│   │   ├── Food.kt                        # Food entity
│   │   └── Order.kt                       # Order and related entities
│   ├── repository/                        # MongoDB repositories
│   │   ├── FoodRepository.kt
│   │   └── OrderRepository.kt
│   ├── service/                           # Business logic
│   │   ├── FoodService.kt
│   │   └── OrderService.kt
│   ├── graphql/                           # GraphQL resolvers
│   │   ├── FoodResolver.kt
│   │   ├── OrderResolver.kt
│   │   └── OrderSubscription.kt
│   ├── pubsub/                            # Event publishing
│   │   └── OrderEventPublisher.kt
│   └── kafka/                             # Kafka integration
│       ├── KafkaConsumer.kt
│       └── KafkaConfig.kt
├── resources/
│   ├── schema.graphqls                   # GraphQL schema
│   └── application.yml                   # Application config
└── test/
    └── kotlin/...                         # Unit and integration tests

k8s/                                        # Kubernetes manifests
├── deployment.yaml                        # App deployment with HPA
├── mongodb-statefulset.yaml               # MongoDB setup
└── kafka-statefulset.yaml                 # Kafka cluster setup

docker-compose.yml                         # Local development setup
Dockerfile                                 # Container image
build.gradle.kts                           # Gradle build configuration
```

## Features

### 1. Query Food Items by Restaurant
**Query**: Get all available food items for a specific restaurant

```graphql
query {
  queryAllFoodByRestaurantId(restaurantId: "rest_001") {
    id
    itemName
    foodType
    price
    description
    available
    createdAt
    updatedAt
  }
}
```

**Response**:
```json
{
  "data": {
    "queryAllFoodByRestaurantId": [
      {
        "id": "food_001",
        "itemName": "Biryani",
        "foodType": "NON_VEG",
        "price": 250.00,
        "description": "Fragrant rice dish with spices and meat",
        "available": true,
        "createdAt": "2024-01-15T10:30:00",
        "updatedAt": "2024-01-15T10:30:00"
      },
      {
        "id": "food_002",
        "itemName": "Paneer Tikka",
        "foodType": "VEG",
        "price": 180.00,
        "description": "Marinated cottage cheese",
        "available": true,
        "createdAt": "2024-01-15T10:30:00",
        "updatedAt": "2024-01-15T10:30:00"
      }
    ]
  }
}
```

### 2. Get Food Item by ID
**Query**: Retrieve details of a specific food item

```graphql
query {
  getFoodById(foodId: "food_001") {
    id
    restaurantId
    itemName
    foodType
    price
    description
  }
}
```

### 3. Place Order
**Mutation**: Create a new food order with items

```graphql
mutation {
  placeOrder(input: {
    restaurantId: "rest_001"
    items: [
      {
        id: "food_001"
        itemName: "Biryani"
        foodType: NON_VEG
        price: 250.00
        quantity: 2
      }
      {
        id: "food_002"
        itemName: "Paneer Tikka"
        foodType: VEG
        price: 180.00
        quantity: 1
      }
    ]
  }) {
    id
    orderId
    restaurantId
    items {
      id
      itemName
      foodType
      price
      quantity
      foodStatus
      packageStatus
    }
    totalPrice
    orderStatus
    packageStatus
    createdAt
    updatedAt
  }
}
```

**Response**:
```json
{
  "data": {
    "placeOrder": {
      "id": "order_123",
      "orderId": "uuid-1234-5678",
      "restaurantId": "rest_001",
      "items": [
        {
          "id": "food_001",
          "itemName": "Biryani",
          "foodType": "NON_VEG",
          "price": 250.00,
          "quantity": 2,
          "foodStatus": "PENDING",
          "packageStatus": "PENDING"
        },
        {
          "id": "food_002",
          "itemName": "Paneer Tikka",
          "foodType": "VEG",
          "price": 180.00,
          "quantity": 1,
          "foodStatus": "PENDING",
          "packageStatus": "PENDING"
        }
      ],
      "totalPrice": 680.00,
      "orderStatus": "PENDING",
      "packageStatus": "PENDING",
      "createdAt": "2024-01-15T10:35:00",
      "updatedAt": "2024-01-15T10:35:00"
    }
  }
}
```

### 4. Update Order Status
**Mutation**: Update the status of an order

```graphql
mutation {
  updateOrderStatus(orderId: "order_123", status: CONFIRMED) {
    id
    orderId
    orderStatus
    updatedAt
  }
}
```

### 5. Subscribe to Order Placed Events
**Subscription**: Real-time updates when new orders are placed

```graphql
subscription {
  onOrderPlaced(restaurantId: "rest_001") {
    id
    orderId
    restaurantId
    items {
      id
      itemName
      quantity
      price
    }
    totalPrice
    orderStatus
    createdAt
  }
}
```

**Event Message**:
```json
{
  "data": {
    "onOrderPlaced": {
      "id": "order_456",
      "orderId": "uuid-9012-3456",
      "restaurantId": "rest_001",
      "items": [
        {
          "id": "food_001",
          "itemName": "Biryani",
          "quantity": 1,
          "price": 250.00
        }
      ],
      "totalPrice": 250.00,
      "orderStatus": "PENDING",
      "createdAt": "2024-01-15T10:40:00"
    }
  }
}
```

### 6. Subscribe to Order Status Updates
**Subscription**: Real-time updates when order status changes

```graphql
subscription {
  onOrderStatusUpdated(restaurantId: "rest_001") {
    id
    orderId
    orderStatus
    packageStatus
    items {
      id
      itemName
      foodStatus
      packageStatus
    }
    updatedAt
  }
}
```

**Event Message**:
```json
{
  "data": {
    "onOrderStatusUpdated": {
      "id": "order_123",
      "orderId": "uuid-1234-5678",
      "orderStatus": "PREPARING",
      "packageStatus": "PENDING",
      "items": [
        {
          "id": "food_001",
          "itemName": "Biryani",
          "foodStatus": "PREPARING",
          "packageStatus": "PENDING"
        }
      ],
      "updatedAt": "2024-01-15T10:45:00"
    }
  }
}
```

## Order Model Details

### Order Item Fields
- **id**: Unique identifier for the order item
- **itemName**: Name of the food item
- **foodType**: VEG or NON_VEG
- **price**: Price of single item
- **quantity**: Number of items ordered
- **foodStatus**: PENDING, PREPARING, READY, SERVED, CANCELLED
- **packageStatus**: PENDING, PACKED, READY_FOR_DELIVERY, IN_TRANSIT, DELIVERED

### Order Fields
- **id**: MongoDB ObjectId
- **orderId**: UUID for order tracking
- **restaurantId**: Restaurant identifier
- **items**: List of ordered items
- **totalPrice**: Sum of all item prices × quantities
- **orderStatus**: PENDING, CONFIRMED, PREPARING, READY, DELIVERED, CANCELLED
- **packageStatus**: PENDING, PACKED, READY_FOR_DELIVERY, IN_TRANSIT, DELIVERED
- **createdAt**: Order creation timestamp
- **updatedAt**: Last modification timestamp

## Setup & Installation

### Prerequisites
- Java 17 or higher
- Docker & Docker Compose
- Kubernetes cluster (for deployment)
- Gradle 8.4+

### Local Development

1. **Clone the repository**
```bash
git clone https://github.com/ganny26/food-order-subscription.git
cd food-order-subscription
```

2. **Start dependencies with Docker Compose**
```bash
docker-compose up -d
```

This starts:
- MongoDB on `localhost:27017`
- Kafka on `localhost:9092`
- Zookeeper on `localhost:2181`

3. **Build the project**
```bash
./gradlew build
```

4. **Run the application**
```bash
./gradlew bootRun
```

The application will be available at `http://localhost:8080/api`

5. **Access GraphQL IDE**
Visit `http://localhost:8080/api/graphiql` for the GraphQL UI

### Environment Configuration

Create/modify `application.yml`:

```yaml
spring:
  data:
    mongodb:
      uri: mongodb://localhost:27017/restaurant_db
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
    consumer:
      group-id: order-group
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      auto-offset-reset: earliest

server:
  port: 8080
  servlet:
    context-path: /api
```

## Kafka Events

### Order Events Topic: `order-events`

**Event Type**: `order.placed`
```json
{
  "eventType": "order.placed",
  "orderId": "order_123",
  "orderOrderId": "uuid-1234-5678",
  "restaurantId": "rest_001",
  "orderStatus": "PENDING",
  "packageStatus": "PENDING",
  "timestamp": "2024-01-15T10:35:00"
}
```

**Event Type**: `order.status.updated`
```json
{
  "eventType": "order.status.updated",
  "orderId": "order_123",
  "orderOrderId": "uuid-1234-5678",
  "restaurantId": "rest_001",
  "orderStatus": "CONFIRMED",
  "packageStatus": "PENDING",
  "timestamp": "2024-01-15T10:40:00"
}
```

**Event Type**: `package.status.updated`
```json
{
  "eventType": "package.status.updated",
  "orderId": "order_123",
  "orderOrderId": "uuid-1234-5678",
  "restaurantId": "rest_001",
  "orderStatus": "PREPARING",
  "packageStatus": "PACKED",
  "timestamp": "2024-01-15T10:45:00"
}
```

**Event Type**: `food.status.updated`
```json
{
  "eventType": "food.status.updated",
  "orderId": "order_123",
  "orderOrderId": "uuid-1234-5678",
  "restaurantId": "rest_001",
  "orderStatus": "PREPARING",
  "packageStatus": "PENDING",
  "timestamp": "2024-01-15T10:50:00"
}
```

## Kubernetes Deployment

### Prerequisites
- Kubernetes cluster (1.24+)
- kubectl configured
- Docker registry access

### Deploy to Kubernetes

1. **Build and push Docker image**
```bash
docker build -t ganny26/restaurant-app:1.0.0 .
docker push ganny26/restaurant-app:1.0.0
```

2. **Deploy MongoDB**
```bash
kubectl apply -f k8s/mongodb-statefulset.yaml
```

3. **Deploy Kafka & Zookeeper**
```bash
kubectl apply -f k8s/kafka-statefulset.yaml
```

4. **Deploy Restaurant App**
```bash
kubectl apply -f k8s/deployment.yaml
```

5. **Verify deployment**
```bash
kubectl get pods
kubectl get svc
kubectl logs -l app=restaurant-app
```

### Access the Application

**Port Forward Service**:
```bash
kubectl port-forward svc/restaurant-app-service 8080:80
```

Then visit `http://localhost:8080/api/graphiql`

## MongoDB Collections

### Foods Collection
```javascript
db.foods.insertOne({
  "_id": ObjectId(),
  "restaurantId": "rest_001",
  "itemName": "Biryani",
  "foodType": "NON_VEG",
  "price": 250,
  "description": "Fragrant rice with meat",
  "available": true,
  "createdAt": ISODate(),
  "updatedAt": ISODate()
})
```

### Orders Collection
```javascript
db.orders.insertOne({
  "_id": ObjectId(),
  "orderId": "uuid-string",
  "restaurantId": "rest_001",
  "items": [
    {
      "id": "food_001",
      "itemName": "Biryani",
      "foodType": "NON_VEG",
      "price": 250,
      "quantity": 2,
      "foodStatus": "PENDING",
      "packageStatus": "PENDING",
      "createdAt": ISODate(),
      "updatedAt": ISODate()
    }
  ],
  "totalPrice": 500,
  "orderStatus": "PENDING",
  "packageStatus": "PENDING",
  "createdAt": ISODate(),
  "updatedAt": ISODate()
})
```

## Testing

### Unit Tests
```bash
./gradlew test
```

### Integration Tests
```bash
./gradlew integrationTest
```

### GraphQL Integration Test Example
```kotlin
@SpringBootTest
@AutoConfigureWebTestClient
class OrderIntegrationTest {
    @Test
    fun testPlaceOrder() {
        val query = """
            mutation {
              placeOrder(input: {restaurantId: "rest_001", items: []}) {
                id
                orderId
              }
            }
        """
        // Test implementation
    }
}
```

## Monitoring & Logging

### Application Logs
```bash
kubectl logs -f deployment/restaurant-app
```

### Kafka Logs
```bash
kubectl logs -f statefulset/kafka
```

### MongoDB Logs
```bash
kubectl logs -f statefulset/mongodb
```

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/graphql` | POST | GraphQL queries, mutations |
| `/api/graphql/subscriptions` | WebSocket | GraphQL subscriptions |
| `/api/graphiql` | GET | GraphQL IDE interface |

## Error Handling

The application handles the following error scenarios:

1. **Invalid Input**: Returns GraphQL validation errors
2. **Restaurant Not Found**: Returns null for queries
3. **MongoDB Connection Error**: Service unavailable (503)
4. **Kafka Connection Error**: Event publishing fails gracefully
5. **Invalid Food Type**: GraphQL enum validation

## Performance Optimization

1. **MongoDB Indexes**: Created on `restaurantId` and `available` fields
2. **Kafka Partitioning**: Orders partitioned by `restaurantId`
3. **Caching**: GraphQL response caching via HTTP headers
4. **Connection Pooling**: MongoDB and Kafka connection pools configured
5. **Horizontal Scaling**: Kubernetes HPA configured for auto-scaling

## Development Guidelines

### Adding New Food
```kotlin
val newFood = foodService.createFood(
    restaurantId = "rest_001",
    itemName = "Samosa",
    foodType = FoodType.VEG,
    price = 50.0,
    description = "Fried pastry with filling"
)
```

### Subscribing to Events
```graphql
subscription {
  onOrderPlaced(restaurantId: "rest_001") {
    id
    orderId
    items { itemName }
    totalPrice
  }
}
```

## Troubleshooting

### Connection Issues
- Verify MongoDB is running: `docker ps | grep mongodb`
- Verify Kafka is running: `docker ps | grep kafka`
- Check logs: `docker logs restaurant_mongodb`

### Subscription Not Receiving Events
1. Ensure WebSocket connection is established
2. Verify Kafka consumer group: `kafka-consumer-groups --list`
3. Check Kafka topic: `kafka-topics --list`

### High Memory Usage
- Adjust JVM opts in `application.yml`
- Scale replicas: `kubectl scale deployment restaurant-app --replicas=5`

## Contributing

1. Create a feature branch
2. Make your changes
3. Add tests
4. Submit a pull request

## License

MIT License

## Support

For issues and questions:
- GitHub Issues: [food-order-subscription/issues](https://github.com/ganny26/food-order-subscription/issues)
- Documentation: See this README
- Email: support@restaurant.com