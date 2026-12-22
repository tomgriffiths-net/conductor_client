<?php
class conductor_client{
    public static function init():void{
        cli::registerAlias("cc","conductor_client");
    }
    public static function command(string $command):void{
        $command = explode(" ", $command);
        if($command[0] === "connect"){
            if(!isset($command[1])){
                echo "IP not set!\n";
                return;
            }

            $port = 8090;
            if(isset($command[2])){
                $port = intval($command[2]);
            }

            self::connect($command[1], $port);
        }
        elseif($command[0] === "password"){
            if(!isset($command[1])){
                echo "Usage: conductor_client password <ip> [port]\n";
                return;
            }
            $port = isset($command[2]) ? intval($command[2]) : 8090;
            echo "communicator2 password of " . $command[1] . ":" . $port . " (empty to use this PC's own): ";
            $password = trim((string) fgets(STDIN));
            echo self::setServerPassword($command[1], $port, $password) ? "Saved\n" : "Failed to save\n";
        }
    }
    /**
     * Saves the communicator2 password of a PC running conductor_server, for when it isn't the same as this PC's own.
     * Only a key worked out from it is saved.
     *
     * @param string $password The password, or "" to use this PC's own key again.
     */
    public static function setServerPassword(string $serverIp, int $serverPort, string $password):bool{
        $keys = settings::read('serverKeys');
        $keys = is_array($keys) ? $keys : [];
        if($password === ""){
            unset($keys[$serverIp . ":" . $serverPort]);
        }
        else{
            $keys[$serverIp . ":" . $serverPort] = bin2hex(communicator2::keyFromPassword($password));
        }
        return settings::set('serverKeys', $keys, true);
    }
    /**
     * Runs a conductor_server call on a PC, with the key saved for it (see setServerPassword()) or else this PC's own.
     */
    private static function call(string $action, array $args, string $serverIp, int $serverPort, int $logLevel=2):mixed{
        $keys = settings::read('serverKeys');
        $key = is_array($keys) && is_string($keys[$serverIp . ":" . $serverPort] ?? null) ? $keys[$serverIp . ":" . $serverPort] : null;
        $result = communicator2::call("conductor_server." . $action, $args, $serverIp, $serverPort, $key, $error, 300);
        if($error !== null){
            mklog($logLevel, "conductor_server." . $action . " on " . $serverIp . ":" . $serverPort . " failed: " . $error . (str_contains($error, "wrong password") ? " (if that PC's communicator2 password isn't the same as this one's, save it with: conductor_client password " . $serverIp . " " . $serverPort . ")" : ""));
            return null;
        }
        return $result;
    }

    /**
     * Connects to a server and starts running jobs.
     * @param string $serverIp The ip of the server.
     * @param int $serverPort The port of the server.
     * @return void
     */
    public static function connect(string $serverIp, int $serverPort=8090):void{
        $errorGettingJob = false;
        $noJobLastTime = false;

        while(true){
            $jobData = self::getJob($serverIp, $serverPort);
            if(!is_array($jobData)){
                if($errorGettingJob === false){
                    $errorGettingJob = true;
                    mklog(2, "Error getting job information (retrying every 60 seconds)");
                }
                sleep(60);
                continue;
            }
            if($errorGettingJob){
                mklog(1, "Connection to job server restored");
                $errorGettingJob = false;
            }

            if(!isset($jobData['id'])){
                if($noJobLastTime === false){
                    echo "No jobs available (retrying every 10 seconds)\n";
                    $noJobLastTime = true;
                }
                sleep(10);
                continue;
            }
            $noJobLastTime = false;

            $jobReturn = null;
            $jobError = true;

            if(isset($jobData['action']) && is_string($jobData['action']) && !empty(trim($jobData['action']))){
                try{
                    mklog(1, "Running job " . $jobData['id']);
                    $jobReturn = eval('return ' . $jobData['action'] . ';');
                    $jobError = false;
                }
                catch(Throwable $throwable){
                    mklog(2, "Failed to run job " . $jobData['id'] . ": " . explode("\n",$throwable)[0]);
                }
            }
            
            $failedToUpdateJob = false;
            while(!self::finishJob($jobData['id'], $jobReturn, $jobError, $serverIp, $serverPort)){
                if($failedToUpdateJob === false){
                    mklog(2, "Failed to update job " . $jobData['id'] . " (retrying every 30 seconds)");
                    $failedToUpdateJob = true;
                }
                sleep(30);
            }
            $failedToUpdateJob = false;
            mklog(1, "Updated job " . $jobData['id']);

            sleep(5);
            
            if(is_file("temp/conductor_client/stop")){
                mklog(1,"Stop file found, stopping");
                return;
            }
        }
    }
    /**
     * Adds a job to the server.
     * @param string $function The function that is the job to do.
     * @param array $requirements The required packages and package versions, package version can be "" for currently installed version on this client.
     * @param null|string $finishFunction An optional function for the server to run when the job is completed.
     * @param null|string $target An optional target for the job.
     * @param string $serverIp The servers ip.
     * @param int $serverPort The servers port.
     * @return null|string The job id on success or false on failure.
     */
    public static function addJob(string $function, array $requirements, ?string $finishFunction, ?string $target, string $serverIp, int $serverPort=8090):?string{
        if(array_is_list($requirements)){
            $requirements = array_fill_keys($requirements, "");
        }
    
        $loadedPackages = pkgmgr::getLoadedPackages();
        foreach($requirements as $requirement => &$requiredVersion){
            if(empty($requiredVersion)){
                if(isset($loadedPackages[$requirement])){
                    $requiredVersion = $loadedPackages[$requirement];
                }
                else{
                    $requiredVersion = "1.0.0";
                }
            }
        }

        $result = self::call("addJob", [$function, $requirements, $finishFunction, $target], $serverIp, $serverPort);

        if(!is_array($result)){
            mklog(2, "Failed to communicate with server");
            return false;
        }
        if(empty($result) || !isset($result['success']) || !is_bool($result['success'])){
            mklog(2, "Got unexpected response from server");
            return false;
        }

        if($result['success']){
            if(isset($result['job_id']) && is_string($result['job_id'])){
                return $result['job_id'];
            }
        }

        if(!isset($result['error']) || !is_string($result['error'])){
            $result['error'] = "Unknown error";
        }
        mklog(2, "Error from server: " . $result['error']);
        return false;
    }
    /**
     * Requests a job from conductor_server through communicator2.
     * @param string $serverIp The ip of the PC running conductor_server.
     * @param int $serverPort The port of its communicator2_server.
     * @return null|array Job data on success, an empty array when there are no jobs available, null on error.
     */
    public static function getJob(string $serverIp, int $serverPort=8090):?array{
        $result = self::call("getJob", [pkgmgr::getLoadedPackages()], $serverIp, $serverPort, 0);

        if(!is_array($result)){
            mklog(0, "Failed to communicate with server");
            return null;
        }

        if(empty($result) || !isset($result['success']) || !is_bool($result['success'])){
            mklog(0, "Received unexpected response from server");
            return null;
        }

        if($result['success']){
            if(isset($result['job']) && is_array($result['job']) && isset($result['job']['id']) && is_string($result['job']['id'])){
                mklog(0, "Received job " . $result['job']['id']);
                return $result['job'];
            }
            else{
                return [];
            }
        }

        if(!isset($result['error']) || !is_string($result['error'])){
            $result['error'] = "Unknown error";
        }

        mklog(0, "Error from server: " . $result['error']);
        return null;
    }
    /**
     * Mark a job as finished.
     * @param string $jobId The job id to mark finished.
     * @param mixed $jobReturn The job actions return value.
     * @param bool $errorCompletingJob Weather there was an error completing the job.
     * @param string $serverIp The server ip.
     * @param int $serverPort The server port.
     * @return bool Weather the server has marked the job as finished.
     */
    public static function finishJob(string $jobId, mixed $jobReturn, bool $errorCompletingJob, string $serverIp, int $serverPort=8090):bool{
        $result = self::call("finishJob", [$jobId, $jobReturn, $errorCompletingJob], $serverIp, $serverPort);
        
        if(!is_array($result)){
            mklog(2, "Failed to communicate with server");
            return false;
        }

        if(empty($result) || !isset($result['success']) || !is_bool($result['success'])){
            mklog(2, "Got unexpected response from server");
            return false;
        }

        if($result['success']){
            return true;
        }

        if(!isset($result['error']) || !is_string($result['error'])){
            $result['error'] = "Unknown error";
        }
        mklog(2, "Error from server: " . $result['error']);
        return false;
    }
}