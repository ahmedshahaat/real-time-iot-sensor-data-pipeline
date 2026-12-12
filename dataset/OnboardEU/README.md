# OnboardEU: Urban light rail vehicle-track interaction for infrastructure condition monitoring


## Description
This dataset provides a data catalogue of axle-box accelerations with corresponding vehicle speed and travelled distance profiles measured on in-service light rail vehicles for rail infrastructure condition monitoring.

The data set was created and published within the mFUND project OnboardEU.

The dataset contains axle-box accelerations for several locations where irregularities on the rails where found by visual inspections. The data are organised as follows: For each location, the corresponding data are contained in one HDF5 file. The HDF5 file contains different groups corresponding to the vehicles which provided the data. Each journey of the vehicle over the location is saved as one dataset in the group.

The metadata are saved as attributes at group level. They contain general metadata (also available in the file `general_metadata.toml`) together with information on the irregularity. Up to the given localisation uncertainty, the distance is relative to the distinctive spot: for spatially isolated irregularities, the ideal position of the irregularity is at distance 0; for spatially extended irregularities, distance 0 denotes the start of the irregularity, which continues with increasing distance. In some cases, additional irregularities have been observed in the area of the described location; these are named in the irregulatity descripion in the metadata. Note that inaccuracies in the positions can occur and that the observed defects might not be complete and develop over time.

An overview in terms of contained number of journeys and vehicles as well as covered time span by the data for each location is given in the file  `dataset_overview.csv`.

## License

The license is specified in the `license.txt` file.
