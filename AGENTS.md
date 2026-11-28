This project is an OpenTherm protocol message collector. It's purpose is to store data or state from OpenTherm messages into the database. The database can be selected on commandline. sqlite and Postgress must be supported.
The database will be read by Grafana and by an interactive UI to produce time graphs of heater and boiler operation. Database structure must support direct usage in Grafana, so graphs that show temperature variations and when the system heats dhw or the heating can be displayed for a day, or a period.

The project supports sqlite and postgres. When designing database or making changes, MySQL usability must be consiedered, alternative design must be considered, if a feature is not supported by MySQL. If the 
design / data could not be supported with MySQL, it must be explicitly acknowledged.

