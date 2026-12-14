R_pc_and_slurm() {
	if command -v sbatch > /dev/null ; then
		export command1 command2;
		command1="module load R/4.0/4.0.2";
		if [ "$1" == "--no-job-name" ]; then
			shift;
			printf -v command2 '%q ' Rscript "$@";
			print_info R $@;
			sbatch -W --export=ALL,command1,command2 run.sbatch;
		else
			printf -v command2 '%q ' Rscript "$@";
			jobname1="${1%.*}_";
			jobname2=$(echo ${@:2} | sed -e "s/ /_/g");
			print_info R $@;
			sbatch -W --export=ALL,command1,command2 --job-name="$jobname1$jobname2" run.sbatch;
		fi;
	else
		if [ "$1" == "--no-job-name" ]; then
			shift;
		fi;
		print_info R $@;
		if [ -d "../report" ]; then
			log_file="../report/$(basename "$1").log";
			set -o pipefail;
			Rscript "$@" 2>&1 | tee "$log_file";
		else
			Rscript "$@";
		fi;
	fi;
} ;

python_pc_and_slurm() {
	if command -v sbatch > /dev/null ; then
		export command1 command2;
		command1="";
		printf -v command2 '%q ' python3 "$@";
		jobname1="${1%.*}_";
		jobname2=$(echo ${@:2} | sed -e "s/ /_/g");
		print_info Python $@;
		sbatch -W --export=ALL,command1,command2 --job-name="$jobname1$jobname2" run.sbatch;
	else
		print_info Python $@;
		if [ -d "../report" ]; then
			log_file="../report/$(basename "$1").log";
			set -o pipefail;
			"$python_env" "$@" 2>&1 | tee "$log_file";
		else
			"$python_env" "$@";
		fi;
	fi;
} ;

print_info() {
	software=$1;
	shift;
	if [ $# == 1 ]; then
		echo "Running ${1} via ${software}, waiting...";
	else
		echo "Running ${1} via ${software} with args = ${@:2}, waiting...";
	fi;
}
