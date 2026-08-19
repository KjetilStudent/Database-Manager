# Database Manager  

This database manager uses object-oriented programming - specifically the Strategy and Observer patterns - to create python APIs for various database management systems (DBMS) and manage them with one function. 
It currently supports basic CRUD (Create Read Update Delete) operations, and four NoSQL DBMS - Redis, Cassandra<sup>1</sup>, MongoDB, and Neo4j. It can easily be expanded to support more functions and DBMS types.  
The manager allows multiple databases to be managed as one, which allows the data to be synchronised across databases.

SKILLS DEMONSTRATED:  
Object-oriented programming  
Database management

REQUIREMENTS:  
Installed applications:  
Redis  
Cassandra<sup>1</sup>  
MongoDB  
Neo4j  
Python libraries:  
redis  
cassandra-driver<sup>1</sup>  
pymongo  
neo4j  

NOTES:  
1. The Cassandra python library is frequently unstable, and as a consequence the Cassandra API might not work properly. Contingency measures are in place to ensure the rest of the script runs properly in such cases.
